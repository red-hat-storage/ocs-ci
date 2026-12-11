import logging

from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

from ocs_ci.helpers.helpers import create_unique_resource_name
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.ocs.ui.base_ui import SeleniumDriver
from ocs_ci.ocs.ui.helpers_ui import format_locator
from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator
from ocs_ci.utility.retry import retry

logger = logging.getLogger(__name__)


class PreMigrationFusionAccessUI(PageNavigator):
    """
    UI page-object for pre-migration Fusion Access for SAN operations.

    Handles the storage cluster and file system claim flows that must be
    completed before any migration to Fusion Access for SAN:

    1. Navigate to **Storage → Fusion Access for SAN** (via PageNavigator).
    2. Click **"Create storage cluster"** on the empty-state landing page.
    3. Select all available worker nodes (per-row checkboxes).
    4. Verify all nodes are checked.
    5. Click the final **"Create storage cluster"** submit button.
    6. Click **"Create file system claim"**, name it, select LUNs, and submit.
    """

    def __init__(self):
        super().__init__()

    def create_fusion_access_storage_cluster(self):
        """
        Create a Fusion Access for SAN storage cluster via the OpenShift Console UI.

        Assumes the browser is already on the Fusion Access for SAN landing page
        (use ``PageNavigator().nav_fusion_access_for_san_page()`` first).

        Steps automated:

        1. Click **"Create storage cluster"** on the empty-state landing page.
        2. Select all worker nodes via individual per-row checkboxes (JS click
           to bypass the PF ``<label>`` overlay).
        3. Verify all node checkboxes are checked using
           ``wait_for_element_attribute`` (``TimeoutSampler``-backed).
        4. Click the final **"Create storage cluster"** submit button.

        Raises:
            TimeoutExpiredError: If any expected UI element is not found within
                its configured timeout.
            AssertionError: If not all node checkboxes are selected after the
                JS clicks and DOM-settle wait.
        """
        logger.info("Step 1: Click 'Create storage cluster' button on the landing page")
        self.take_screenshot("fusion_access_landing_page")
        self.do_click(
            locator=self.fusion_access_storage_cluster["create_storage_cluster_btn"],
            timeout=60,
            enable_screenshot=True,
        )
        self.page_has_loaded(retries=10)
        self.take_screenshot("create_storage_cluster_wizard")

        logger.info("Step 2: Select all nodes — clicking each unchecked row checkbox")
        locator = self.fusion_access_storage_cluster["node_row_checkboxes"]
        logger.info(
            "Waiting for worker node checkboxes to appear on the wizard page..."
        )
        self.wait_for_element_to_be_present(locator=locator, timeout=120)
        driver = SeleniumDriver()
        for attempt in range(1, 4):
            node_checkboxes = self.get_elements(locator)
            assert node_checkboxes, (
                "No node checkboxes found on the 'Create storage cluster' page. "
                "At least one worker node must be present."
            )
            unchecked = [cb for cb in node_checkboxes if not cb.is_selected()]
            if not unchecked:
                break
            logger.info(
                f"Attempt {attempt}: clicking {len(unchecked)} unchecked "
                f"checkbox(es) out of {len(node_checkboxes)}"
            )
            for checkbox in unchecked:
                driver.execute_script("arguments[0].click();", checkbox)
            self.wait_for_element_attribute(
                locator=locator,
                attribute="checked",
                attribute_value="true",
                timeout=15,
                sleep=1,
            )
        self.take_screenshot("all_nodes_selected")

        logger.info("Step 3: Verify all node checkboxes are selected")
        node_checkboxes = self.get_elements(locator)
        checked = [cb for cb in node_checkboxes if cb.is_selected()]
        assert len(checked) == len(node_checkboxes), (
            f"Only {len(checked)} of {len(node_checkboxes)} node checkboxes are selected "
            "after attempting to select all nodes."
        )
        logger.info(f"Verified: all {len(checked)} node(s) selected")

        summary_elements = self.get_elements(
            self.fusion_access_storage_cluster["nodes_selected_summary"]
        )
        if summary_elements:
            logger.info(f"Node selection summary: '{summary_elements[0].text}'")

        logger.info("Waiting for non-zero disk count in node selection summary...")
        self.wait_for_element_to_be_present(
            locator=self.fusion_access_storage_cluster["nodes_selected_with_disks"],
            timeout=60,
        )
        summary_elements = self.get_elements(
            self.fusion_access_storage_cluster["nodes_selected_summary"]
        )
        if summary_elements:
            logger.info(f"Final node selection summary: '{summary_elements[0].text}'")

        logger.info("Step 4: Click the 'Create storage cluster' submit button")
        self.do_click(
            locator=self.fusion_access_storage_cluster[
                "submit_create_storage_cluster_btn"
            ],
            timeout=60,
            enable_screenshot=True,
        )
        self.take_screenshot("storage_cluster_creation_submitted")
        logger.info("Fusion Access storage cluster creation submitted successfully")

    def create_fusion_access_filesystem(self, num_luns=2, fs_claim_name=None):
        """
        Create a Fusion Access for SAN file system claim via the OpenShift Console UI.

        Assumes the browser is already on the Fusion Access for SAN page
        (use ``PageNavigator().nav_fusion_access_for_san_page()`` first) and that
        a storage cluster already exists.

        Steps automated:

        1. Wait for **"Create file system claim"** to become enabled, then click it.
        2. Enter a unique file system claim name.
        3. Select up to ``num_luns`` LUNs from the Select LUNs table (default: 2).
           If fewer LUNs are listed (e.g. only 1), select all available and continue.
        4. Click **"Create file system claim"** submit.
        5. Wait until the claim appears and reaches a healthy/ready status.

        Args:
            num_luns (int): Preferred number of LUNs to select. Defaults to 2.
                When fewer rows are available, all available LUNs are selected
                instead (at least 1 is required).
            fs_claim_name (str): Optional claim name. When None, a unique name is
                generated via ``create_unique_resource_name``.

        Returns:
            str: The file system claim name that was submitted.

        Raises:
            TimeoutExpiredError: If a required UI element is not found in time.
            AssertionError: If no LUN rows are available in the table.
        """
        if fs_claim_name is None:
            fs_claim_name = create_unique_resource_name("fs-claim", "fusion")

        # Step 1 — Wait for storage cluster readiness, then open the claim form.
        # While infra is not ready PF sets aria-disabled="true" (and pf-m-aria-disabled /
        # pf-m-in-progress). Selenium element_to_be_clickable ignores aria-disabled, so
        # wait on that attribute instead until it is removed (button turns blue).
        create_btn = self.fusion_access_storage_cluster["create_file_system_claim_btn"]
        logger.info(
            "Step 1: Waiting for 'Create file system claim' button to become enabled "
            "(aria-disabled cleared)"
        )
        self.wait_for_element_attribute(
            locator=create_btn,
            attribute="aria-disabled",
            attribute_value=None,
            timeout=1800,
            sleep=5,
        )
        logger.info("Step 1: Clicking 'Create file system claim' button")

        self.do_click(
            locator=create_btn,
            timeout=30,
            enable_screenshot=True,
        )
        self.page_has_loaded(retries=15)
        self.take_screenshot("create_file_system_claim_page")

        # Step 2 — Enter claim name. Pre-filled value must be cleared with
        # Ctrl+A / Delete so React onChange updates correctly.
        logger.info(f"Step 2: Entering file system claim name: '{fs_claim_name}'")
        name_locator = self.fusion_access_storage_cluster[
            "file_system_claim_name_input"
        ]
        self.wait_for_element_to_be_present(locator=name_locator, timeout=60)
        self.clear_with_ctrl_a_del(locator=name_locator, timeout=30)
        self.do_send_keys(locator=name_locator, text=fs_claim_name)
        self.take_screenshot("file_system_claim_name_entered")

        # Step 3 — Select LUNs (label click; checkbox input is under <label>).
        # aria-labels are 0-based: "Select row 0", "Select row 1", ...
        # Prefer num_luns when enough rows exist; if fewer (e.g. only 1), use all.
        logger.info(
            f"Step 3: Selecting up to {num_luns} LUN(s) from the 'Select LUNs' table"
        )
        available_luns = 0
        for i in range(num_luns):
            lun_locator = format_locator(
                self.fusion_access_storage_cluster["lun_row_label"], i=i
            )
            if i == 0:
                self.wait_for_element_to_be_present(locator=lun_locator, timeout=60)
                available_luns = 1
            elif self.get_elements(lun_locator):
                available_luns += 1
            else:
                break
        assert available_luns >= 1, (
            "No LUN rows available in the 'Select LUNs' table. "
            "At least one LUN is required to create a file system claim."
        )
        if available_luns < num_luns:
            logger.warning(
                f"Only {available_luns} LUN(s) available (requested {num_luns}); "
                "proceeding with available LUN(s)"
            )
        for i in range(available_luns):
            lun_locator = format_locator(
                self.fusion_access_storage_cluster["lun_row_label"], i=i
            )
            self.do_click(
                locator=lun_locator,
                timeout=30,
                enable_screenshot=(i == available_luns - 1),
            )
            logger.info(f"Selected LUN row {i}")
        self.take_screenshot("luns_selected")

        # Step 4 — Submit the form. While incomplete the button has
        # aria-disabled="true"; once name + LUNs are set the attribute is removed.
        logger.info("Step 4: Waiting for submit button to become enabled")
        submit_locator = self.fusion_access_storage_cluster[
            "submit_file_system_claim_btn"
        ]
        self.wait_for_element_attribute(
            locator=submit_locator,
            attribute="aria-disabled",
            attribute_value=None,
            timeout=60,
            sleep=1,
        )
        logger.info("Step 4: Clicking 'Create file system claim' submit button")
        self.do_click(
            locator=submit_locator,
            timeout=30,
            enable_screenshot=True,
        )
        self.page_has_loaded(retries=15)
        self.take_screenshot("file_system_claim_submitted")
        logger.info(
            f"File system claim '{fs_claim_name}' creation submitted successfully"
        )

        # Step 5 — Return to Fusion Access for SAN (if not already there) and
        # wait for the claim to appear with a healthy/ready status.
        logger.info(
            f"Step 5: Waiting for file system claim '{fs_claim_name}' to become ready"
        )
        self.nav_fusion_access_for_san_page()
        self.wait_for_filesystem_claim_ready(fs_claim_name)
        logger.info(f"File system claim '{fs_claim_name}' is ready")
        return fs_claim_name

    @retry((AssertionError, TimeoutExpiredError), tries=40, delay=30, backoff=1)
    def wait_for_filesystem_claim_ready(self, fs_claim_name):
        """
        Wait until the file system claim is listed and shows a healthy status.

        Retries every 30 seconds for up to ~20 minutes (40 x 30s).

        Args:
            fs_claim_name (str): Name of the file system claim to wait for.

        Raises:
            AssertionError: If the claim row or healthy status is not present yet.
            TimeoutExpiredError: If a UI wait helper times out during a retry.
        """
        row_xpath, row_by = format_locator(
            self.fusion_access_storage_cluster["file_system_claim_row_by_name"],
            fs_claim_name=fs_claim_name,
        )
        assert self.check_element_presence(
            (row_by, row_xpath), timeout=20
        ), f"File system claim '{fs_claim_name}' not found in the table"
        logger.info(f"File system claim '{fs_claim_name}' found in the table")

        status_xpath, status_by = format_locator(
            self.fusion_access_storage_cluster["file_system_claim_status_ok_by_name"],
            fs_claim_name=fs_claim_name,
        )
        try:
            WebDriverWait(self.driver, 25).until(
                EC.presence_of_element_located((status_by, status_xpath))
            )
        except Exception:
            assert False, (
                f"File system claim '{fs_claim_name}' is not in "
                "Healthy/Ready/OK/Succeeded/Available state yet"
            )
        logger.info(
            f"File system claim '{fs_claim_name}' health status is ready/healthy"
        )

    def create_fusion_access_vm(self):
        """
        Placeholder: create a VM using the Fusion Access ``*-vm`` StorageClass.

        Depends on filesystem creation above. Full automation will land in a
        separate PR (section B).

        Raises:
            NotImplementedError: Always — implementation tracked for a follow-up PR.
        """
        raise NotImplementedError(
            "Premigration Fusion Access VM creation is not implemented yet. "
            "Tracked as section B (separate PR): create VM on the FS StorageClass."
        )
