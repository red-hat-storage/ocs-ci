import json
import logging
import uuid
import requests
import os
import time

from selenium.webdriver.common.by import By
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
    StaleElementReferenceException,
)
from selenium.webdriver.support.ui import WebDriverWait

from ocs_ci.ocs.ui.helpers_ui import format_locator
from ocs_ci.ocs.ocp import get_ocp_url
from ocs_ci.ocs import constants, exceptions
from ocs_ci.ocs.ui.page_objects.confirm_dialog import ConfirmDialog
from ocs_ci.ocs.ui.page_objects.object_storage import ObjectStorage
from ocs_ci.ocs.ui.base_ui import SeleniumDriver
from ocs_ci.utility import version
from ocs_ci.utility.utils import generate_folder_with_files

logger = logging.getLogger(__name__)


class BucketsTab(ObjectStorage, ConfirmDialog):
    """
    A class representation for abstraction of Buckets tab related OpenShift UI actions
    """

    # Methods can directly access locators via self.bucket_tab, self.generic_locators etc.
    # No need to explicitly import or assign them

    def nav_s3_vector_tab(self):
        """
        Navigate to the S3 Vector tab within the Object Storage Buckets page.

        Follows the Fluent Interface / POM pattern: the parent returns the child
        page object so callers can chain directly into S3 Vector operations.

        Returns:
            S3VectorTab: page object for the S3 Vector tab.
        """
        logger.info("Navigating to Object Storage Buckets page")
        self.navigate_buckets_page()
        self.page_has_loaded(sleep_time=2)

        logger.info("Clicking S3 Vector tab")
        self.do_click(
            self.s3_vector_loc["s3_vector_tab_button"], enable_screenshot=True
        )
        self.page_has_loaded(sleep_time=2)
        logger.info("Successfully navigated to S3 Vector tab")

        from ocs_ci.ocs.ui.page_objects.s3_vector_tab import S3VectorTab

        return S3VectorTab()

    def wait_for_bucket_creation_to_settle(self, form_url: str, timeout: int = 60):
        """
        Wait for the console to finish routing away from a bucket creation form.

        The console redirects to the new resource's detail page asynchronously
        after submit. Returning before that redirect lands makes the caller's next
        navigation race the console and act on a page that is about to be replaced.

        Args:
            form_url (str): URL of the creation form, captured before clicking submit.
            timeout (int): Seconds to wait for the console to route away from it.

        Raises:
            exceptions.TimeoutExpiredError: If the console is still on form_url
                after the timeout, which means the submit did not go through.
        """
        try:
            WebDriverWait(SeleniumDriver(), timeout).until(
                lambda driver: driver.current_url != form_url
            )
        except TimeoutException as err:
            self.take_screenshot()
            self.copy_dom()
            raise exceptions.TimeoutExpiredError(
                f"Bucket creation did not complete within {timeout}s, "
                f"still on the creation form {form_url}"
            ) from err

        self.page_has_loaded(sleep_time=2)
        logger.info(f"Bucket creation settled on {SeleniumDriver().current_url}")

    def create_bucket_ui(self, method: str, return_name: bool = False):
        """
        Creates a bucket via UI using specified method.

        Note: For new code, consider using create_bucket_ui_with_details() which always
        returns a consistent type (tuple[ObjectStorage, str]).

        Args:
            method (str): Creation method, either 'obc' or 's3'.
            return_name (bool): If True, returns tuple of (ObjectStorage, bucket_name).
                               If False, returns ObjectStorage (for backward compatibility).

        Returns:
            ObjectStorage or tuple: Instance of ObjectStorage class or tuple of (ObjectStorage, bucket_name).

        Raises:
            ValueError: If method is not 'obc' or 's3'.
        """
        self.do_click(self.bucket_tab["create_bucket_button"])
        if method == "obc":
            return self.create_bucket_via_obc(return_name)
        elif method == "s3":
            return self.create_bucket_via_s3(return_name)
        else:
            raise ValueError(f"Invalid method: {method}")

    def create_bucket_via_obc(self, return_name: bool = False):
        """
        Creates bucket via OBC with improved dropdown handling.

        Args:
            return_name (bool): If True, returns tuple of (ObjectStorage, bucket_name).
                               If False, returns ObjectStorage (for backward compatibility).

        Returns:
            ObjectStorage or tuple: Instance of ObjectStorage class or tuple of (ObjectStorage, bucket_name).

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        name_generator = f"test-bucket-obc-{uuid.uuid4()}"

        logger.info("Clicking create bucket via OBC button")
        self.do_click(self.bucket_tab["create_bucket_button_obc"])
        self.do_send_keys(self.bucket_tab["obc_bucket_name_input"], name_generator)
        logger.info("Selecting storage class")
        try:
            # Try primary locator first
            try:
                logger.info("Trying to find dropdown by data-test attribute")
                self.do_click(self.bucket_tab["storage_class_dropdown"])
                logger.info("Dropdown found")
            except NoSuchElementException:
                # Fallback to aria label if data-test not found
                logger.info("Trying to find dropdown by aria label")

            logger.info("Selecting noobaa storage class option")
            self.do_click(self.bucket_tab["storage_class_noobaa_option"])

        except NoSuchElementException:
            logger.exception("Failed to select storage class")
            raise

        logger.info("Clicking submit button to create OBC")
        form_url = SeleniumDriver().current_url
        self.do_click(self.bucket_tab["submit_button_obc"])

        logger.info("Waiting for OBC to be created")
        self.wait_for_bucket_creation_to_settle(form_url)

        if return_name:
            return ObjectStorage(), name_generator
        return ObjectStorage()

    def create_bucket_via_s3(self, return_name: bool = False):
        """
        Creates bucket via S3 method.

        Args:
            return_name (bool): If True, returns tuple of (ObjectStorage, bucket_name).
                               If False, returns ObjectStorage (for backward compatibility).

        Returns:
            ObjectStorage or tuple: Instance of ObjectStorage class or tuple of (ObjectStorage, bucket_name).

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        name_generator = f"test-bucket-s3-{uuid.uuid4()}"

        self.do_click(self.bucket_tab["create_bucket_button_s3"])
        self.do_send_keys(self.bucket_tab["s3_bucket_name_input"], name_generator)
        form_url = SeleniumDriver().current_url
        self.do_click(self.bucket_tab["submit_button_obc"])

        logger.info(f"Waiting for bucket {name_generator} to be created")
        self.wait_for_bucket_creation_to_settle(form_url)

        if return_name:
            return ObjectStorage(), name_generator
        return ObjectStorage()

    def create_bucket_ui_with_details(self, method: str) -> tuple[ObjectStorage, str]:
        """
        Creates a bucket via UI using specified method and returns both ObjectStorage and bucket name.
        This method always returns both values for predictable behavior.

        Args:
            method (str): Method to use for bucket creation ('obc' or 's3').

        Returns:
            tuple[ObjectStorage, str]: Always returns tuple of (ObjectStorage instance, bucket name).

        Raises:
            ValueError: If method is not 'obc' or 's3'.
        """
        self.do_click(self.bucket_tab["create_bucket_button"])
        if method == "obc":
            return self.create_bucket_via_obc_with_details()
        elif method == "s3":
            return self.create_bucket_via_s3_with_details()
        else:
            raise ValueError(f"Invalid method: {method}")

    def create_bucket_via_obc_with_details(self) -> tuple[ObjectStorage, str]:
        """
        Creates bucket via OBC and returns both ObjectStorage and bucket name.
        This method always returns both values for predictable behavior.

        Returns:
            tuple[ObjectStorage, str]: Always returns tuple of (ObjectStorage instance, bucket name).

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        # Call the existing method with return_name=True to get both values
        return self.create_bucket_via_obc(return_name=True)

    def create_bucket_via_s3_with_details(self) -> tuple[ObjectStorage, str]:
        """
        Creates bucket via S3 and returns both ObjectStorage and bucket name.
        This method always returns both values for predictable behavior.

        Returns:
            tuple[ObjectStorage, str]: Always returns tuple of (ObjectStorage instance, bucket name).

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        # Call the existing method with return_name=True to get both values
        return self.create_bucket_via_s3(return_name=True)

    def create_folder_in_bucket(
        self, bucket_name: str = None, folder_name: str = None
    ) -> str:
        """
        Creates folder in specified bucket and uploads a file to it.

        Args:
            bucket_name (str, optional): Name of the bucket. If None, uses first bucket.
            folder_name (str, optional): Name of the folder. If None, generates random name.

        Returns:
            str: Name of the created folder.

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        # Note That object must be uploaded to the folder before navigating out of the bucket,
        # else the folder will be vanished

        if bucket_name:
            self.do_click(f"//tr//a[contains(text(), '{bucket_name}')]", By.XPATH)
        else:
            self.do_click(self.bucket_tab["first_bucket"])

        if not folder_name:
            folder_name = f"test-folder-{uuid.uuid4()}"

        self.do_click(self.bucket_tab["create_folder_button"])
        self.do_send_keys(self.bucket_tab["folder_name_input"], folder_name)
        self.do_click(self.bucket_tab["submit_button_folder"])

        # Get folder path and file generator
        folder_path, file_generator = generate_folder_with_files(num_files=400)

        # Create all files by consuming the generator
        files = list(file_generator)  # This creates all files
        logger.info(f"Created {len(files)} files in folder")

        logger.info("=== DEBUG: STARTING FILE UPLOAD ===")

        try:
            # Find the hidden file input
            file_input = self.driver.find_element(
                By.XPATH, "//input[@type='file'][@webkitdirectory]"
            )
            logger.info("Found directory input")

            logger.info(f"Files in folder: {os.listdir(folder_path)}")
            logger.info(
                "File input attributes before: "
                f"{self.driver.execute_script('return arguments[0].attributes;', file_input)}"
            )

            # Make the input visible but keep directory requirement
            self.driver.execute_script(
                """
                arguments[0].style.display = 'block';
                arguments[0].style.visibility = 'visible';
                arguments[0].style.height = '1px';
                arguments[0].style.width = '1px';
                arguments[0].style.opacity = '1';
            """,
                file_input,
            )
            logger.info("Modified file input for direct interaction")
            attrs = self.driver.execute_script(
                "return arguments[0].attributes;", file_input
            )
            logger.info(f"File input attributes after: {attrs}")

            logger.info(f"Sending folder path: {folder_path}")
            file_input.send_keys(folder_path)

            # Allow plenty of time for all files to be uploaded
            logger.info("Waiting 45 seconds for files to be fully uploaded...")
            time.sleep(45)
            logger.info("File upload wait completed")

            return folder_name

        except NoSuchElementException:
            logger.exception("Error during file upload")
            raise

    def get_buckets_list(self) -> list:
        """
        Get list of all buckets using href pattern

        Returns:
            list: List of bucket names as strings
        """
        buckets = self.get_elements(self.bucket_tab["bucket_list_items"])
        # Extract text from elements immediately to avoid stale element references later
        bucket_names = [bucket.text for bucket in buckets]
        logger.debug(f"Found {len(bucket_names)} buckets")
        return bucket_names

    def create_multiple_buckets_ui(
        self, s3_buckets: int = 0, obc_buckets: int = 0
    ) -> list:
        """
        Creates multiple S3 and OBC buckets.

        Args:
            s3_buckets (int): Number of S3 buckets to create.
            obc_buckets (int): Number of OBC buckets to create.

        Returns:
            list: List of created bucket names.

        Raises:
            ValueError: If both s3_buckets and obc_buckets are 0.
        """
        if s3_buckets <= 0 and obc_buckets <= 0:
            raise ValueError("At least one bucket type must have a positive count")

        created_buckets = []

        self.navigate_buckets_page()
        self.refresh_page()
        self.page_has_loaded(sleep_time=2)

        # Create S3 buckets
        for i in range(s3_buckets):
            logger.debug(f"Creating S3 bucket #{i + 1}")
            bucket = self.create_bucket_ui(method="s3")
            created_buckets.append(bucket)

            if i < s3_buckets - 1 or obc_buckets > 0:
                self.navigate_buckets_page()
                self.page_has_loaded(sleep_time=2)
                logger.info("Navigated back to buckets page for next creation")

        # Create OBC buckets
        for i in range(obc_buckets):
            logger.debug(f"Creating OBC bucket #{i + 1}")
            bucket = self.create_bucket_ui(method="obc")
            created_buckets.append(bucket)

            if i < obc_buckets - 1:
                self.navigate_buckets_page()
                self.page_has_loaded(sleep_time=2)
                logger.info("Navigated back to buckets page for next creation")

        logger.info(f"Successfully created {len(created_buckets)} buckets")
        return created_buckets

    def navigate_to_bucket_by_name(self, bucket_name: str):
        """
        Navigate to a specific bucket by clicking on its name in the buckets list.

        Args:
            bucket_name (str): Name of the bucket to navigate to.

        Raises:
            NoSuchElementException: If bucket with given name is not found.
        """
        logger.info(f"Navigating to bucket: {bucket_name}")
        # Use XPath to find the bucket link by name
        bucket_link_locator = f"//tr//a[contains(text(), '{bucket_name}')]"
        self.do_click(bucket_link_locator, By.XPATH)
        logger.info(f"Successfully navigated to bucket: {bucket_name}")

    def has_pagination_controls(self) -> bool:
        """
        Check if pagination controls are visible by attempting to find the next button.

        Returns:
            bool: True if pagination controls are found, False otherwise
        """
        try:
            element_found = (
                len(self.get_elements(self.bucket_tab["pagination_next_button"])) > 0
            )
            logger.info(
                f"Pagination controls {'found' if element_found else 'not found'}"
            )
            return element_found
        except (NoSuchElementException, TimeoutException):
            logger.exception("Error checking pagination controls")
            return False

    def navigate_to_next_page(self) -> bool:
        """
        Navigate to the next page of buckets if available.

        Returns:
            bool: True if successfully navigated to next page, False otherwise
        """
        try:
            current_page_buckets = self.get_buckets_list()
            logger.info(
                f"Current page has {len(current_page_buckets)} buckets before navigation"
            )

            logger.info("Clicking next page button to move to next page")
            self.do_click(self.bucket_tab["pagination_next_button"])
            logger.info("Waiting for page to load after pagination")
            self.page_has_loaded(sleep_time=2)

            new_page_buckets = self.get_buckets_list()
            logger.info(
                f"New page has {len(new_page_buckets)} buckets after navigation"
            )

            current_page_set = set(current_page_buckets)
            new_page_set = set(new_page_buckets)
            if current_page_set == new_page_set:
                logger.warning(
                    "Navigation appears to have occurred, but bucket lists are identical"
                )
            else:
                logger.info(
                    f"Successfully navigated to next page: found {len(new_page_set - current_page_set)} new buckets"
                )

            return True
        except (
            NoSuchElementException,
            TimeoutException,
            StaleElementReferenceException,
        ):
            logger.exception("Error navigating to next page")
            return False

    def navigate_to_previous_page(self) -> bool:
        """
        Navigate to the previous page of buckets if available.

        Returns:
            bool: True if successfully navigated to previous page, False otherwise
        """
        try:
            current_page_buckets = self.get_buckets_list()
            logger.info(
                f"Current page has {len(current_page_buckets)} buckets before navigation"
            )

            logger.info("Clicking previous page button to move to previous page")
            self.do_click(self.bucket_tab["pagination_prev_button"])
            logger.info("Waiting for page to load after pagination")
            self.page_has_loaded(sleep_time=2)

            new_page_buckets = self.get_buckets_list()
            logger.info(
                f"New page has {len(new_page_buckets)} buckets after navigation"
            )

            current_page_set = set(current_page_buckets)
            new_page_set = set(new_page_buckets)
            if current_page_set == new_page_set:
                logger.warning(
                    "Navigation appears to have occurred, but bucket lists are identical"
                )
            else:
                diff_count = len(new_page_set - current_page_set)
                logger.info(
                    f"Successfully navigated to previous page: found {diff_count} different buckets"
                )

            return True
        except (
            NoSuchElementException,
            TimeoutException,
            StaleElementReferenceException,
        ):
            logger.exception("Error navigating to previous page")
            return False

    def delete_bucket_ui(
        self,
        delete_via: str,
        expect_fail: bool,
        resource_name: str,
        provider: str = constants.S3_PROVIDER_NOOBAA,
    ):
        """
        Delete an Object Bucket via the UI

        Args:
            delete_via (str): delete via 'OB/Actions' or via 'three dots'
            expect_fail (bool): verify if OB removal fails with proper PopUp message
            resource_name (str): Object Bucket Claim's name. The resource with its suffix will be deleted
            provider (str): Storage provider - constants.S3_PROVIDER_NOOBAA or
                constants.S3_PROVIDER_RGW_INTERNAL.

        """
        logger.info(f"Attempting to delete bucket: {resource_name}")
        self.navigate_buckets_page(provider=provider)

        logger.info(f"Searching for bucket: {resource_name}")
        self.do_send_keys(self.generic_locators["search_resource_field"], resource_name)
        time.sleep(2)

        if delete_via == "three_dots":
            try:
                logger.info("Clicking action button")
                self.do_click(
                    self.bucket_tab["bucket_action_button"], enable_screenshot=True
                )
                time.sleep(1)

                logger.info("Selecting delete option from dropdown")
                self.do_click(
                    self.bucket_tab["bucket_delete_option"], enable_screenshot=True
                )
                time.sleep(1)

                logger.info(
                    f"Attempting to enter bucket name for confirmation: {resource_name}"
                )

                time.sleep(1.5)

                try:
                    dialog = self.driver.find_element(
                        By.CSS_SELECTOR, "[data-ouia-component-type*='ModalContent']"
                    )
                    dialog.click()
                    time.sleep(0.5)

                    input_field = dialog.find_element(By.CSS_SELECTOR, "input")
                    input_field.clear()
                    input_field.send_keys(resource_name)
                    logger.info(
                        "Successfully entered bucket name in confirmation dialog"
                    )
                except (NoSuchElementException, StaleElementReferenceException):
                    logger.exception("Failed to enter bucket name")
                    self.take_screenshot()
                    self.copy_dom()

                logger.info("Clicking confirm button")
                self.do_click(
                    self.bucket_tab["bucket_confirm_button"], enable_screenshot=True
                )
                logger.info(
                    f"Successfully initiated deletion of bucket: {resource_name}"
                )
                time.sleep(5)

            except (
                NoSuchElementException,
                TimeoutException,
                StaleElementReferenceException,
            ):
                logger.exception("Error during bucket deletion")
                self.take_screenshot()
                self.copy_dom()

                if not expect_fail:
                    logger.info("Falling back to standard deletion method")
                    try:
                        self.delete_resource(delete_via, resource_name)
                    except Exception:
                        logger.exception("Fallback deletion also failed")
                        if not expect_fail:
                            raise
        else:
            logger.info("Using 'Actions' approach for deletion")
            self.delete_resource(delete_via, resource_name)

        if expect_fail:

            def _check_three_dots_disabled(text):
                logger.info(text)
                # locator of three_dots btn aligned with the specific resource name
                locator = (
                    f"//tr[contains(., '{resource_name}')]//button[@data-test='kebab-button'] | "
                    f"//td[@data-label='Name' and normalize-space()='{resource_name}']"
                    "/following-sibling::td//button[@aria-label='Kebab toggle']",
                    By.XPATH,
                )
                # when three_dots element is active attribute 'disabled' does not exist
                # it could be disabled="true" or with no value
                try:
                    self.wait_for_element_attribute(
                        locator,
                        attribute="disabled",
                        attribute_value="true",
                        timeout=5,
                        sleep=1,
                    )
                except exceptions.TimeoutExpiredError:
                    self.wait_for_element_attribute(
                        locator,
                        attribute="disabled",
                        attribute_value=None,
                        timeout=5,
                        sleep=1,
                    )

                # this popup is not available on ODF 4.18 and above
                if self.ocp_version_semantic < version.VERSION_4_18:
                    # PopUp is not reachable via Selenium driver. It does not appear in DOM
                    URL = f"{get_ocp_url()}/locales/resource.json?lng=en&ns=plugin__odf-console"

                    cookies = self.driver.get_cookies()
                    session = requests.Session()
                    for cookie in cookies:
                        session.cookies.set(cookie["name"], cookie["value"])

                    popup_str = (
                        "The corresponding ObjectBucketClaim must be deleted first."
                    )
                    logger.info(f"Send req to {URL}. Get PopUp with {popup_str}")

                    resp = session.get(url=URL, verify=False)
                    json_resp = resp.json()

                    assert (
                        popup_str == json_resp[popup_str]
                    ), f"No expected Popup. See full response: \n {json.dumps(json_resp)}"

            _check_three_dots_disabled("check three dots inactive automatically")
            self.refresh_page()
            self.page_has_loaded(sleep_time=2)
            _check_three_dots_disabled("check three dots inactive after refresh")

    def upload_folder_to_bucket(self, folder_path: str, wait_time: int = 2) -> None:
        """
        Upload a folder to the bucket.

        Args:
            folder_path (str): Path to the folder to upload.
            wait_time (int): Time to wait after upload (default: 2 seconds).

        Raises:
            exceptions.TimeoutExpiredError: If the folder does not appear
                  in the bucket after upload.
        """
        file_input = self.driver.find_element(
            self.bucket_tab["file_input_directory"][1],
            self.bucket_tab["file_input_directory"][0],
        )
        self.driver.execute_script(
            "arguments[0].style.display = 'block'; arguments[0].style.visibility = 'visible';",
            file_input,
        )
        file_input.clear()
        file_input.send_keys(folder_path)
        time.sleep(wait_time)
        folder_name = os.path.basename(folder_path)
        try:
            self.wait_for_element_to_be_present(
                format_locator(self.bucket_tab["uploaded_folder_name"], folder_name),
            )
            logger.info(f"Upload verified: {folder_name} appears in bucket")
        except TimeoutException as err:
            raise exceptions.TimeoutExpiredError(
                f"Upload failed: {folder_name} not found in bucket"
            ) from err

    def navigate_to_bucket(
        self, bucket_name: str, provider: str = constants.S3_PROVIDER_NOOBAA
    ) -> None:
        """
        Navigate to object storage and select the specific test bucket by name.

        Args:
            bucket_name (str): Name of the bucket to navigate to.
            provider (str): Storage provider - constants.S3_PROVIDER_NOOBAA or
                constants.S3_PROVIDER_RGW_INTERNAL.

        """
        obj_storage = self.nav_object_storage_page()
        if provider != constants.S3_PROVIDER_NOOBAA:
            obj_storage.select_storage_provider(provider)
        logger.info(f"Navigating to bucket: {bucket_name}")
        bucket_link_locator = f"//tr//a[contains(text(), '{bucket_name}')]"
        self.do_click((bucket_link_locator, By.XPATH))
        self.page_has_loaded()
        logger.info(f"Successfully navigated into bucket: {bucket_name}")

    def navigate_into_folder(self, folder_name: str) -> None:
        """
        Click a folder link in the object browser to navigate into it.

        Args:
            folder_name (str): Name of the folder to navigate into.
        """
        folder_locator = format_locator(
            self.bucket_tab["folder_link_by_name"], folder_name
        )
        self.do_click(folder_locator)
        self.page_has_loaded()
        logger.info(f"Navigated into folder: {folder_name}")

    def wait_for_object_listed(self, object_name, timeout=30):
        """
        Wait for an object or folder to appear in the object browser listing.

        Args:
            object_name (str): Name of the object or folder to wait for.
            timeout (int): Seconds to wait before timing out.

        """
        locator = format_locator(self.bucket_tab["file_name_text"], object_name)
        WebDriverWait(self.driver, timeout).until(
            lambda d: self.get_elements(locator),
            message=f"'{object_name}' not found in object browser within {timeout}s",
        )

    def is_object_listed(self, object_name):
        """
        Check if an object or folder is visible in the object browser listing.

        Args:
            object_name (str): Name of the object or folder.

        Returns:
            bool: True if the object is listed, False otherwise.

        """
        locator = format_locator(self.bucket_tab["file_name_text"], object_name)
        return bool(self.get_elements(locator))

    def navigate_to_folder_and_enable_versions(
        self,
        folder_name: str,
        bucket_name: str,
        navigation_wait_time: int = 2,
        versions_load_wait_time: int = 3,
    ) -> None:
        """
        Navigate to the test folder and enable version listing.

        Args:
            folder_name (str): Name of the folder to navigate to.
            bucket_name (str): Name of the bucket to work with.
            navigation_wait_time (int): Time to wait after navigation (default: 2 seconds).
            versions_load_wait_time (int): Time to wait for versions to load (default: 3 seconds).
        """
        logger.info("Navigating to folder and showing versions")
        self.navigate_to_bucket(bucket_name)

        logger.info(f"Clicking on folder link to navigate into folder: {folder_name}")
        self.do_click(self.bucket_tab["first_folder_link"])

        time.sleep(navigation_wait_time)
        logger.info("Clicking 'List all versions' toggle")
        self.do_click(self.bucket_tab["list_all_versions_toggle"])

        time.sleep(versions_load_wait_time)
        logger.info(
            f"Successfully navigated to folder '{folder_name}' and enabled version listing"
        )

    def navigate_to_bucket_permissions(self, bucket_name: str = None):
        """
        Navigate to bucket permissions tab.

        Args:
            bucket_name (str, optional): Name of the bucket. If None, uses first bucket.

        Returns:
            BucketsTabPermissions: Instance of BucketsTabPermissions page object.

        Raises:
            NoSuchElementException: If UI elements are not found.
        """
        from ocs_ci.ocs.ui.page_objects.bucket_tab_permissions import (
            BucketsTabPermissions,
        )

        if not bucket_name:
            self.do_click(self.bucket_tab["bucket_list_items"])
            self.do_click(self.bucket_tab["permissions_tab"])
            self.do_click(self.bucket_tab["bucket_policy_tab"])
            return BucketsTabPermissions()

        bucket_elements = self.get_elements(self.bucket_tab["bucket_list_items"])

        for bucket_element in bucket_elements:
            if bucket_element.text != bucket_name:
                continue

            bucket_element.click()
            break
        else:
            available_buckets = [elem.text for elem in bucket_elements]
            raise NoSuchElementException(
                f"Bucket '{bucket_name}' not found in bucket list. "
                f"Available buckets: {available_buckets}. "
                "Verify bucket name exists and is visible on current page."
            )

        self.do_click(self.bucket_tab["permissions_tab"])
        self.do_click(self.bucket_tab["bucket_policy_tab"])
        return BucketsTabPermissions()

    def navigate_to_properties_tab(self, bucket_name):
        """
        Navigate into a bucket and open its Properties tab (the Object Lock surface).

        Args:
            bucket_name (str): Name of the bucket to open.

        Returns:
            ObjectLockTab: Instance of the Object Lock page object.
        """
        from ocs_ci.ocs.ui.page_objects.object_lock_tab import ObjectLockTab

        self.navigate_to_bucket(bucket_name)
        logger.info(f"Opening Properties tab for bucket '{bucket_name}'")
        self.do_click(self.bucket_tab["properties_tab"], enable_screenshot=True)
        self.page_has_loaded()
        return ObjectLockTab()

    def preview_object_content(self, object_key, timeout=15):
        """
        Open the Preview of an object in the object browser and return its
        text content.

        Assumes the object contains UTF-8 text.

        Args:
            object_key (str): The S3 object key visible in the object browser.
            timeout (int): Seconds to wait for the preview tab to open.

        Returns:
            str: The text content of the previewed object.

        """
        kebab_locator = format_locator(self.bucket_tab["object_row_kebab"], object_key)
        self.do_click(kebab_locator, enable_screenshot=True)

        locator = self.bucket_tab["object_action_preview"]
        with self.run_in_new_tab(locator, timeout=timeout):
            # Read the content directly from the DOM - browsers consistently
            # render text/plain blobs inside a <pre> tag.
            content = self.driver.find_element(By.TAG_NAME, "pre").text

        logger.info(f"Preview content length for '{object_key}': {len(content)}")
        return content
