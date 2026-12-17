"""
VirtualMachine UI Page Objects for OpenShift Virtualization.

The classes mirror the screens seen in the UI:

    VirtualMachinesPage          Virtualization > VirtualMachines (project tree, Create button)
    CreateVirtualMachineWizard   'Create' > wizard (Deployment details ... Review and create)
    VirtualMachineDetailsPage    Single VM view (status, Actions menu, Overview/Snapshots tabs)

Entry point: ``PageNavigator.navigate_virtualmachines_page()`` returns ``VirtualMachinesPage``.
"""

import logging
from ocs_ci.utility.utils import TimeoutSampler
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
    WebDriverException,
)
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.ocs.ui.base_ui import wait_for_element_to_be_visible
from ocs_ci.ocs.ui.helpers_ui import format_locator
from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator
from ocs_ci.utility.retry import retry

logger = logging.getLogger(__name__)


class VirtualMachineBase(PageNavigator):
    """
    Behaviour shared by all VirtualMachine pages (welcome modal handling).
    """

    def dismiss_welcome_modal_if_present(self, wait_for_modal=False, timeout=15):
        """
        Dismiss any overlay modal currently blocking the page.

        Args:
            wait_for_modal (bool): If True, poll until the modal appears or timeout
                                   expires before attempting to close it.
            timeout (int): Seconds to wait for the modal when wait_for_modal=True.

        Returns:
            VirtualMachineBase: self, to allow chaining
        """
        locator = self.vm_loc["modal_close_button"]
        if wait_for_modal:
            try:
                wait_for_element_to_be_visible(locator, timeout=timeout)
                self.do_click(locator)
                logger.info("Dismissed modal")
            except TimeoutException:
                logger.info("No modal appeared within timeout")
            return self
        els = self.get_elements(locator)
        if els and els[0].is_displayed():
            self.do_click(locator)
            logger.info("Dismissed modal")
            return self
        logger.info("No modal to dismiss")
        return self


class VirtualMachinesPage(VirtualMachineBase):
    """
    Virtualization > VirtualMachines page.
    """

    def click_create_virtualmachine(self):
        """
        Click on the 'Create' button (top-right). It opens the creation wizard
        directly, on the Deployment details step.

        Dismisses any blocking welcome modal before attempting the click

        Returns:
            CreateVirtualMachineWizard: the creation wizard page object
        """
        self.dismiss_welcome_modal_if_present()
        try:
            self.do_click(self.vm_loc["create_vm_button"])
        except WebDriverException:
            self.click_with_script(self.vm_loc["create_vm_button"])
            logger.info("Clicked Create VirtualMachine button via JS fallback")
            return CreateVirtualMachineWizard()
        logger.info("Clicked Create VirtualMachine button")
        return CreateVirtualMachineWizard()


class CreateVirtualMachineWizard(VirtualMachineBase):
    """
    Create VirtualMachine wizard: Deployment details, Guest OS, Boot source,
    Compute resources, Customization, Review and create.
    """

    def enter_vm_name(self, vm_name):
        """
        Enter the VM name in the Deployment details step.

        Args:
            vm_name (str): Name to give the VirtualMachine

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        logger.info(f"Entering VM name: {vm_name}")
        self.do_clear(self.vm_loc["vm_name_input"])
        self.do_send_keys(self.vm_loc["vm_name_input"], vm_name)
        logger.info(f"Entered VM name: {vm_name}")
        return self

    def select_location_project(self, namespace):
        """
        In the Deployment details step, click the edit pencil next to
        Location > Project, open the Project dropdown, search for the namespace,
        and select it.

        Args:
            namespace (str): Name of the project/namespace to select

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        self.scroll_into_view(self.vm_loc["location_edit_pencil"])
        self.do_click(self.vm_loc["location_edit_pencil"])
        logger.info("Clicked edit pencil for VM creation location")

        self.scroll_into_view(self.vm_loc["location_project_dropdown"])
        self.do_click(self.vm_loc["location_project_dropdown"])
        logger.info("Opened Project dropdown under Location")

        wait_for_element_to_be_visible(
            locator=self.vm_loc["location_project_search_input"], timeout=10
        )
        self.do_send_keys(self.vm_loc["location_project_search_input"], namespace)
        logger.info(f"Typed '{namespace}' in project search")

        project_opt_loc = format_locator(
            self.vm_loc["location_project_option_tmpl"], namespace=namespace
        )
        wait_for_element_to_be_visible(locator=project_opt_loc, timeout=20)
        self.do_click(project_opt_loc)
        logger.info(f"Selected project '{namespace}' in VM creation location")
        return self

    def click_next_button(self):
        """
        Click the 'Next' button on the current wizard step.

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        self.do_click(self.vm_loc["creation_wizard_next"])
        logger.info("Clicked Next button")
        return self

    def select_guest_os_other_linux(self):
        """
        On the Guest OS step select the 'Other Linux' card (3rd card).

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        self.do_click(self.vm_loc["guest_os_other_linux"])
        logger.info("Selected 'Other Linux' card")
        return self

    def select_guest_os(self):
        """
        Open the 'Guest operating system type' dropdown, collect all
        centos.stream* options and select the one with the highest version number.

        Returns:
            str: Text of the selected option (e.g. 'centos.stream11')
        """
        self.do_click(self.vm_loc["guest_os_type_dropdown"])

        options_locator = self.vm_loc["guest_os_type_centos_stream_options"]
        wait_for_element_to_be_visible(locator=options_locator, timeout=20)
        elements = self.get_elements(options_locator)
        if not elements:
            raise RuntimeError(
                "No centos.stream* options found in Guest OS type dropdown"
            )

        def _version(el):
            text = el.text.strip()
            # text is e.g. 'centos.stream10'; extract the trailing integer
            suffix = text.replace("centos.stream", "")
            return int(suffix) if suffix.isdigit() else 0

        latest = max(elements, key=_version)
        selected_text = latest.text.strip()
        latest.click()
        logger.info(f"Selected Guest OS type: {selected_text} (latest centos.stream)")
        return selected_text

    def has_existing_boot_volume_centos_stream(self):
        """
        Check if any centos-stream boot volume row is already present on the
        Boot source step.

        Returns:
            bool: True if at least one centos-stream boot volume is visible, False otherwise.
        """
        options_locator = self.vm_loc["boot_volume_centos_stream_options"]
        elements = self.get_elements(options_locator)
        return any(e.is_displayed() for e in elements)

    def select_boot_volume_centos_stream_latest(self):
        """
        On the Boot source step click on the centos-stream volume row with the
        highest version number.

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        options_locator = self.vm_loc["boot_volume_centos_stream_options"]
        wait_for_element_to_be_visible(locator=options_locator, timeout=30)
        elements = self.get_elements(options_locator)
        if not elements:
            raise RuntimeError(
                "No centos-stream* boot volume rows found on Boot source page"
            )

        def _version(el):
            text = el.text.strip()
            # text is e.g. 'centos-stream10'; extract the trailing integer
            suffix = text.replace("centos-stream", "")
            return int(suffix) if suffix.isdigit() else 0

        latest = max(elements, key=_version)
        selected_text = latest.text.strip()
        logger.info(f"Selecting boot volume: {selected_text} (latest centos-stream)")
        latest.click()
        logger.info(f"Selected boot volume: {selected_text}")
        return self

    def add_boot_volume_via_dialog(self, vm_name):
        """
        On the Boot source step, click 'Add volume', fill in the Add Volume
        dialog, and save.

        Steps performed inside the dialog:

        1. Source type: select 'Volume / Use volume already available on the
           cluster'.
        2. Volume project: open dropdown, select and click it.
        3. Volume name: open dropdown, select the first option (highest
           centos-stream version).
        4. Destination Volume name: type ``<vm_name>-volume``.
        5. StorageClass: open dropdown, select the option ending with '-vm'.
        6. Click Save.

        Args:
            vm_name (str): The VM name generated for this run; used to derive
                the destination volume name (``<vm_name>-volume``).

        Returns:
            str: The destination volume name.
        """
        logger.info("Clicking 'Add volume' button on Boot source page")
        self.do_click(self.vm_loc["boot_source_add_volume_button"])
        logger.info("Clicked 'Add volume' button on Boot source page")

        logger.info("Opening Source type dropdown")
        self.do_click(self.vm_loc["add_volume_source_type_dropdown"])
        logger.info("Opened Source type dropdown")

        wait_for_element_to_be_visible(
            locator=self.vm_loc["add_volume_source_use_existing_volume"], timeout=10
        )
        logger.info("Selecting 'Volume / Use volume already available on the cluster'")
        self.do_click(self.vm_loc["add_volume_source_use_existing_volume"])
        logger.info("Selected 'Volume / Use volume already available on the cluster'")

        logger.info("Opening Volume project dropdown")
        self.do_click(self.vm_loc["add_volume_project_dropdown"])
        logger.info("Opened Volume project dropdown")

        logger.info(
            "Typing 'openshift-virtualization-os-images' in Volume project search"
        )
        self.do_send_keys(
            self.vm_loc["add_volume_project_search_input"],
            "openshift-virtualization-os-images",
        )
        logger.info(
            "Typed 'openshift-virtualization-os-images' in Volume project search"
        )

        logger.info("Selecting 'openshift-virtualization-os-images' project")
        self.do_click(
            format_locator(
                self.vm_loc["add_volume_project_option_tmpl"],
                project="openshift-virtualization-os-images",
            )
        )
        logger.info("Selected 'openshift-virtualization-os-images' project")

        logger.info("Opening Volume name dropdown")
        self.do_click(self.vm_loc["add_volume_name_dropdown"])
        logger.info("Opened Volume name dropdown")

        first_centos_loc = self.vm_loc["add_volume_first_centos_stream_option"]
        wait_for_element_to_be_visible(locator=first_centos_loc, timeout=20)
        first_centos_els = self.get_elements(first_centos_loc)
        selected_vol_text = first_centos_els[0].text.strip() if first_centos_els else ""
        logger.info(
            f"Selecting Volume name: '{selected_vol_text}' (first centos-stream)"
        )
        self.do_click(first_centos_loc)
        logger.info(
            f"Selected Volume name: '{selected_vol_text}' (first centos-stream)"
        )

        dest_volume_name = f"{vm_name}-volume"
        logger.info(f"Entering destination Volume name: '{dest_volume_name}'")
        self.scroll_into_view(self.vm_loc["add_volume_destination_name_input"])
        self.do_clear(self.vm_loc["add_volume_destination_name_input"])
        self.do_send_keys(
            self.vm_loc["add_volume_destination_name_input"], dest_volume_name
        )
        logger.info(f"Entered destination Volume name: '{dest_volume_name}'")

        logger.info("Opening StorageClass dropdown")
        self.scroll_into_view(self.vm_loc["add_volume_storageclass_dropdown"])
        self.do_click(self.vm_loc["add_volume_storageclass_dropdown"])
        logger.info("Opened StorageClass dropdown")

        logger.info("Selecting StorageClass ending with '-vm'")
        self.do_click(self.vm_loc["add_volume_storageclass_vm_option"])
        logger.info("Selected StorageClass ending with '-vm'")

        logger.info("Clicking Save in Add Volume dialog")
        self.scroll_into_view(self.vm_loc["add_volume_save_button"])
        self.do_click(self.vm_loc["add_volume_save_button"])
        logger.info("Clicked Save in Add Volume dialog")

        return dest_volume_name

    def wait_for_clone_in_progress_to_finish(self, timeout=1200):
        """
        After saving the Add Volume dialog, wait for the 'Clone in progress'
        badge to disappear from the boot volume row on the Boot source step.
        The clone can take up to 15 minutes.

        Args:
            timeout (int): Maximum seconds to wait for the clone to finish
                (default 1200s = 20 minutes).

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining

        Raises:
            TimeoutExpiredError: If the badge is still present after *timeout*.
        """
        clone_loc = self.vm_loc["boot_volume_clone_in_progress"]

        # Phase 1: wait up to 60 s for the badge to appear.
        badge_appeared = False
        for sample in TimeoutSampler(timeout=60, sleep=2, func=lambda: None):
            if any(e.is_displayed() for e in self.get_elements(clone_loc)):
                logger.info("'Clone in progress' badge detected")
                badge_appeared = True
                break

        if not badge_appeared:
            logger.info(
                "'Clone in progress' badge never appeared — clone already finished"
            )
            return self

        # Phase 2: poll until the badge disappears.
        logger.info(f"Waiting up to {timeout} s for 'Clone in progress' to finish...")
        for sample in TimeoutSampler(timeout=timeout, sleep=5, func=lambda: None):
            try:
                els = self.get_elements(clone_loc)
            except NoSuchElementException:
                els = []
            if not els or not any(e.is_displayed() for e in els):
                logger.info("'Clone in progress' badge is gone — volume is ready")
                return self

        raise TimeoutExpiredError(
            f"'Clone in progress' did not finish within {timeout} s"
        )

    def select_boot_volume_by_name(self, volume_name):
        """
        On the Boot source step, click the row whose name cell exactly matches
        ``volume_name``.  This selects the cloned destination volume created by
        :meth:`add_boot_volume_via_dialog`

        Args:
            volume_name (str): Exact name of the volume row to select

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        locator = format_locator(
            self.vm_loc["boot_volume_row_by_name_tmpl"], volume_name=volume_name
        )
        wait_for_element_to_be_visible(locator=locator, timeout=30)
        logger.info(f"Selecting boot volume row: '{volume_name}'")
        self.do_click(locator)
        logger.info(f"Selected boot volume row: '{volume_name}'")
        return self

    def select_compute_size_small(self):
        """
        On the Compute resources step select the General Purpose card to reveal
        the size dropdown, then open it and select 'small: 1 CPUs, 2 GiB Memory'.

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        self.do_click(self.vm_loc["compute_general_purpose_card"])
        logger.info("Selected General Purpose instance type card")
        self.do_click(self.vm_loc["compute_size_dropdown"])
        logger.info("Opened size dropdown")
        self.do_click(self.vm_loc["compute_size_small_option"])
        logger.info("Selected compute size: small: 1 CPUs, 2 GiB Memory")
        return self

    def edit_rootdisk_storageclass_to_vm(self):
        """
        On the Customization step, navigate to the Storage tab, open the kebab
        menu for rootdisk, click Edit, change the StorageClass to the '-vm'
        option, and save the dialog.

        Returns:
            CreateVirtualMachineWizard: self, to allow chaining
        """
        self.do_click(self.vm_loc["customization_storage_tab"])
        logger.info("Clicked Storage tab on Customization page")

        self.do_click(self.vm_loc["rootdisk_kebab_button"])
        logger.info("Clicked rootdisk kebab button")

        self.do_click(self.vm_loc["rootdisk_kebab_edit"])
        logger.info("Clicked Edit option in rootdisk kebab menu")

        self.scroll_into_view(self.vm_loc["edit_disk_storageclass_dropdown"])
        self.do_click(self.vm_loc["edit_disk_storageclass_dropdown"])
        logger.info("Opened StorageClass dropdown in Edit Disk dialog")

        self.do_click(self.vm_loc["edit_disk_storageclass_vm_option"])
        logger.info("Selected StorageClass ending with '-vm'")

        self.scroll_into_view(self.vm_loc["edit_disk_save_button"])
        self.do_click(self.vm_loc["edit_disk_save_button"])
        logger.info("Clicked Save in Edit Disk dialog")
        return self

    def click_create_virtualmachine_submit(self):
        """
        Click the 'Create VirtualMachine' button on the Review and create step.
        The UI then lands on the details page of the new VM.

        Returns:
            VirtualMachineDetailsPage: details page of the VM being created
        """
        self.do_click(self.vm_loc["create_vm_submit_button"], enable_screenshot=True)
        logger.info("Clicked Create VirtualMachine submit button")
        return VirtualMachineDetailsPage()


class VirtualMachineDetailsPage(VirtualMachineBase):
    """
    Single VirtualMachine view: status, Actions menu (Control, Clone,
    Take snapshot), Overview and Snapshots tabs.
    """

    @retry(
        (AssertionError, TimeoutExpiredError, TimeoutException),
        tries=30,
        delay=30,
        backoff=1,
    )
    def wait_for_vm_running(self):
        """
        Wait up to 15 minutes for the Status field to show 'Running'.
        Each attempt probes for up to 5 s; the retry loop provides the
        remaining wait budget (30 tries × 30 s delay = 15 minutes).

        Returns:
            bool: True once the Running status is visible
        """
        logger.info("Checking for Running status on VM detail page...")
        wait_for_element_to_be_visible(
            locator=self.vm_loc["vm_status_running"], timeout=5
        )
        logger.info("VM status is now: Running")
        return True

    @retry(
        (AssertionError, TimeoutExpiredError, TimeoutException),
        tries=20,
        delay=10,
        backoff=1,
    )
    def wait_for_vm_stopped(self):
        """
        Wait for the Status field to show 'Stopped'.
        Each attempt probes for up to 5 s; the retry loop provides the
        remaining wait budget (20 tries × 10 s delay = ~3.5 minutes).

        Returns:
            bool: True once the Stopped status is visible
        """
        logger.info("Checking for Stopped status on VM detail page...")
        wait_for_element_to_be_visible(
            locator=self.vm_loc["vm_status_stopped"], timeout=5
        )
        logger.info("VM status is now: Stopped")
        return True

    def wait_for_vm_stopped_long(self, timeout=600):
        """
        Wait up to 10 minutes for the VM status to reach 'Stopped' after a
        snapshot restore.

        Args:
            timeout (int): Maximum seconds to wait (default 600 = 10 minutes).

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info(
            f"Waiting up to {timeout} s for VM status to reach Stopped "
            "(may pass through WaitingForVolumeBinding)..."
        )
        for sample in TimeoutSampler(timeout=timeout, sleep=5, func=lambda: None):
            stopped_els = self.get_elements(self.vm_loc["vm_status_stopped"])
            if stopped_els and stopped_els[0].is_displayed():
                logger.info("VM status is now: Stopped")
                return self
        raise TimeoutExpiredError(f"VM did not reach Stopped status within {timeout} s")

    def ensure_cloned_vm_running(self):
        """
        After clone submission the UI lands on the cloned VM detail page.
        Check whether the VM reaches Running or Stopped within 6 minutes.
        If Stopped, start it via Actions > Control > Start and wait for Running.
        If Running, return immediately.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Checking cloned VM status (up to 4 min for Running)...")

        # Keep checking both Running and Stopped until one appears
        for sample in TimeoutSampler(timeout=360, sleep=3, func=lambda: None):
            running_els = self.get_elements(self.vm_loc["vm_status_running"])
            running = bool(running_els) and running_els[0].is_displayed()

            if running:
                logger.info("Cloned VM is already Running")
                return self

            stopped_els = self.get_elements(self.vm_loc["vm_status_stopped"])
            stopped = bool(stopped_els) and stopped_els[0].is_displayed()

            if stopped:
                logger.info(
                    "Cloned VM is Stopped — starting via Actions > Control > Start"
                )
                self.click_actions_menu()
                self.click_actions_control_then_start()
                logger.info("Start issued — waiting for Running status...")
                self.wait_for_vm_running()
                return self

        raise TimeoutExpiredError(
            "Cloned VM status did not appear (neither Running nor Stopped) within 6 minutes"
        )

    def click_actions_menu(self):
        """
        Click on Actions menu on the VM detail page.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Actions menu")
        self.do_click(self.vm_loc["actions_button"])
        logger.info("Clicked Actions menu")
        return self

    def stop_vm_and_wait(self):
        """
        Navigate to the Overview tab, stop the VM via Actions > Control > Stop,
        and wait for the Stopped status.

        Combines the four-step sequence used whenever a test needs to power
        off a running VM:

        1. Click the Overview tab.
        2. Open the Actions menu.
        3. Click Control > Stop.
        4. Wait for Stopped status.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        self.click_vm_detail_overview_tab()
        self.click_actions_menu()
        self.click_actions_control_then_stop()
        self.wait_for_vm_stopped()
        logger.info("VM status reached: Stopped")
        return self

    def click_actions_control_then_stop(self):
        """
        From the Actions menu click Control (submenu) then Stop.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Actions > Control")
        self.do_click(self.vm_loc["actions_control_menu"])
        logger.info("Clicking Stop")
        self.do_click(self.vm_loc["actions_stop_option"], enable_screenshot=True)
        logger.info("Clicked Stop")
        return self

    def click_actions_control_then_start(self):
        """
        From the Actions menu click Control (submenu) then Start.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Actions > Control")
        self.do_click(self.vm_loc["actions_control_menu"])
        logger.info("Clicking Start")
        self.do_click(self.vm_loc["actions_start_option"], enable_screenshot=True)
        logger.info("Clicked Start")
        return self

    def click_actions_clone(self):
        """
        From an open Actions menu click Clone to open the Clone popup.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Clone from Actions menu")
        self.do_click(self.vm_loc["actions_clone_option"])
        logger.info("Clicked Clone from Actions menu")
        return self

    def get_clone_vm_name(self):
        """
        Read the pre-filled VM name from the Clone VirtualMachine popup.

        Returns:
            str: The clone VM name shown in the Name field.
        """
        name_input = self.vm_loc["clone_vm_name_input"]
        wait_for_element_to_be_visible(locator=name_input, timeout=20)
        clone_name = self.get_element_attribute(
            name_input, "value"
        ) or self.get_element_text(name_input)
        logger.info(f"Clone VM name from popup: '{clone_name}'")
        return clone_name

    def tick_start_vm_once_created(self):
        """
        Tick the 'Start VirtualMachine once created' checkbox in the Clone popup.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        checkbox_locator = self.vm_loc["clone_start_vm_checkbox"]
        if not self.get_checkbox_status(locator=checkbox_locator, timeout=20):
            self.do_click(checkbox_locator)
            logger.info("Checked 'Start VirtualMachine once created'")
        else:
            logger.info("'Start VirtualMachine once created' was already checked")
        return self

    def click_clone_submit_button(self):
        """
        Click the Clone button at the bottom of the Clone VirtualMachine popup,
        wait for the clone to complete (the button changes from 'Cloning' to
        'Close'), click Close and wait for the dialog to disappear.

        Returns:
            VirtualMachineDetailsPage: details page of the cloned VM
        """
        logger.info("Clicking Clone submit button")
        self.do_click(self.vm_loc["clone_submit_button"], enable_screenshot=True)
        logger.info("Clicked Clone submit button — waiting for clone to complete...")

        logger.info("Waiting up to 5 min for the Close button to appear")
        self.do_click(
            self.vm_loc["clone_close_button"],
            timeout=300,
            enable_screenshot=True,
            use_fallback=False,
        )
        logger.info("Clicked Close button — waiting for clone dialog to close...")

        dialog_loc = self.vm_loc["dialog_overlay"]
        try:
            for sample in TimeoutSampler(timeout=60, sleep=2, func=lambda: None):
                try:
                    els = self.get_elements(dialog_loc)
                except NoSuchElementException:
                    els = []
                if not els or not any(e.is_displayed() for e in els):
                    logger.info("Clone dialog closed")
                    break
        except TimeoutExpiredError:
            logger.warning("Clone dialog did not close within 60 s — proceeding anyway")
        return VirtualMachineDetailsPage()

    def click_actions_take_snapshot(self):
        """
        From an open Actions menu click 'Take snapshot' to open the Take
        snapshot popup.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking 'Take snapshot' from Actions menu")
        self.do_click(self.vm_loc["actions_take_snapshot_option"])
        logger.info("Clicked 'Take snapshot' from Actions menu")
        return self

    def click_take_snapshot_save(self):
        """
        Click the 'Save' button inside the 'Take snapshot' popup.
        The snapshot name is auto-filled so no input is required.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Save in Take snapshot popup")
        self.do_click(self.vm_loc["take_snapshot_save_button"], enable_screenshot=True)
        logger.info("Clicked Save in Take snapshot popup")
        return self

    def click_vm_detail_snapshots_tab(self):
        """
        Click the 'Snapshots' tab on the VM detail page.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Snapshots tab")
        self.do_click(self.vm_loc["vm_detail_snapshots_tab"])
        logger.info("Clicked Snapshots tab")
        return self

    def click_vm_detail_overview_tab(self):
        """
        Click the 'Overview' tab on the VM detail page.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Overview tab")
        self.do_click(self.vm_loc["vm_detail_overview_tab"])
        logger.info("Clicked Overview tab")
        self.page_has_loaded()
        return self

    @retry(
        (AssertionError, TimeoutExpiredError, TimeoutException),
        tries=20,
        delay=15,
        backoff=1,
    )
    def wait_for_snapshot_succeeded(self):
        """
        Wait up to 5 minutes (20 tries × 15 s delay) for the snapshot row
        Status column to show 'Succeeded'.

        Returns:
            bool: True once the Succeeded status is visible
        """
        logger.info("Checking for Succeeded snapshot status...")
        wait_for_element_to_be_visible(
            locator=self.vm_loc["snapshot_row_status_succeeded"], timeout=5
        )
        logger.info("Snapshot status is now: Succeeded")
        return True

    def click_snapshot_kebab_and_restore(self):
        """
        Click the kebab menu on the snapshot row then select
        'Restore VirtualMachine from snapshot'.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        self.scroll_into_view(self.vm_loc["snapshot_kebab_button"])
        logger.info("Clicking snapshot row kebab menu")
        self.do_click(self.vm_loc["snapshot_kebab_button"])
        logger.info("Clicked snapshot row kebab menu")

        logger.info("Clicking 'Restore VirtualMachine from snapshot'")
        self.do_click(self.vm_loc["snapshot_kebab_restore_option"])
        logger.info("Clicked 'Restore VirtualMachine from snapshot'")
        return self

    def click_restore_snapshot_confirm(self):
        """
        Click the 'Restore' button in the 'Restore snapshot' confirmation popup.

        Returns:
            VirtualMachineDetailsPage: self, to allow chaining
        """
        logger.info("Clicking Restore in confirmation popup")
        self.do_click(self.vm_loc["restore_snapshot_confirm_button"])
        logger.info("Clicked Restore in confirmation popup")
        return self
