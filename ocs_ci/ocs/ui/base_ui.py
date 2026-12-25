from contextlib import contextmanager
from pathlib import Path
import datetime
import logging
import os
import gc
import time
import traceback
import zipfile
from functools import reduce

import pyotp
from selenium import webdriver
from selenium.common.exceptions import (
    TimeoutException,
    WebDriverException,
    NoSuchElementException,
    StaleElementReferenceException,
    ElementClickInterceptedException,
    InvalidSessionIdException,
)
from selenium.webdriver.remote.webdriver import WebDriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support import expected_conditions as ec
from selenium.webdriver.support.ui import WebDriverWait
from urllib.parse import urlparse
from webdriver_manager.chrome import ChromeDriverManager
from ocs_ci.framework import config
from ocs_ci.framework import config as ocsci_config
from ocs_ci.helpers.helpers import get_current_test_name
from ocs_ci.ocs import constants
from ocs_ci.ocs.constants import HCI_PROVIDER_CLIENT_PLATFORMS
from ocs_ci.ocs.exceptions import (
    NotSupportedProxyConfiguration,
    TimeoutExpiredError,
)
from ocs_ci.ocs.ocp import get_ocp_url
from ocs_ci.ocs.ui.views import locators_for_current_ocp_version, login as login_view
from ocs_ci.ocs.ui.llm_tools.locator_fallback import LocatorFallback
from ocs_ci.utility.templating import Templating
from ocs_ci.utility.retry import retry
from ocs_ci.utility import version
from ocs_ci.utility.utils import (
    TimeoutSampler,
    get_kubeadmin_password,
    get_ocp_version,
)

logger = logging.getLogger(__name__)


def wait_for_element_to_be_clickable(locator, timeout=30):
    """
    Wait for an element to be clickable.

    Args:
        locator (tuple): A tuple containing the locator strategy (e.g., By.ID, By.XPATH) and the locator value.
        timeout (int): Maximum time (in seconds) to wait for the element to be clickable. Defaults to 30 seconds.

    Returns:
        selenium.webdriver.remote.webelement.WebElement: The clickable web element.

    """
    wait = WebDriverWait(SeleniumDriver(), timeout)
    try:
        web_element = wait.until(ec.element_to_be_clickable((locator[1], locator[0])))
    except TimeoutException:
        take_screenshot()
        copy_dom()
        raise
    return web_element


def wait_for_element_to_be_visible(locator, timeout=30):
    """
    Wait for element to be visible. Use when Web element is not have to be clickable (icons, disabled btns, etc.)
    Method does not fail when Web element not found

    Args:
         locator (tuple): (GUI element needs to operate on (str), type (By)).
         timeout (int): Looks for a web element until timeout (sec) occurs

    Returns:
        selenium.webdriver.remote.webelement.WebElement: Visible web element.
    """
    wait = WebDriverWait(SeleniumDriver(), timeout)
    try:
        web_element = wait.until(
            ec.visibility_of_element_located((locator[1], locator[0]))
        )
    except TimeoutException:
        take_screenshot()
        copy_dom()
        raise
    return web_element


class BaseUI:
    """
    Base Class for UI Tests

    """

    def __init__(self):
        self.driver = SeleniumDriver()
        if self.__class__.__name__ != BaseUI.__name__:
            logger.info(f"You are on * {repr(self)} *")
        base_ui_logs_dir = os.path.join(
            os.path.expanduser(ocsci_config.RUN["log_dir"]),
            f"ui_logs_dir_{ocsci_config.RUN['run_id']}",
        )
        logger.info(f"UI logs directory class {base_ui_logs_dir}")
        self.screenshots_folder = os.path.join(
            base_ui_logs_dir,
            "screenshots_ui",
            get_current_test_name(),
        )
        self.dom_folder = os.path.join(
            base_ui_logs_dir,
            "dom",
            get_current_test_name(),
        )
        if not os.path.isdir(self.screenshots_folder):
            Path(self.screenshots_folder).mkdir(parents=True, exist_ok=True)
        logger.debug(f"screenshots folder:{self.screenshots_folder}")

        if not os.path.isdir(self.dom_folder):
            Path(self.dom_folder).mkdir(parents=True, exist_ok=True)
        logger.debug(f"dom files folder:{self.dom_folder}")

        # Don't remove self.ocp_version as it's heavily used in child classes
        self.ocp_version = get_ocp_version()
        self.running_ocp_semantic_version = version.get_semantic_ocp_running_version()
        self.ocp_version_full = version.get_semantic_ocp_version_from_config()
        self.ocs_version_semantic = version.get_semantic_ocs_version_from_config()
        self.ocp_version_semantic = version.get_semantic_ocp_version_from_config()

        self.page_nav = self.deep_get(locators_for_current_ocp_version(), "page")
        self.generic_locators = self.deep_get(
            locators_for_current_ocp_version(), "generic"
        )
        self.validation_loc = self.deep_get(
            locators_for_current_ocp_version(), "validation"
        )
        self.dep_loc = self.deep_get(locators_for_current_ocp_version(), "deployment")
        self.pvc_loc = self.deep_get(locators_for_current_ocp_version(), "pvc")
        self.bp_loc = self.deep_get(locators_for_current_ocp_version(), "block_pool")
        self.sc_loc = self.deep_get(locators_for_current_ocp_version(), "storageclass")
        self.ocs_loc = self.deep_get(locators_for_current_ocp_version(), "ocs_operator")
        self.bucketclass = self.deep_get(
            locators_for_current_ocp_version(), "bucketclass"
        )
        self.mcg_stores = self.deep_get(
            locators_for_current_ocp_version(), "mcg_stores"
        )
        self.acm_page_nav = self.deep_get(
            locators_for_current_ocp_version(), "acm_page"
        )
        self.obc_loc = self.deep_get(locators_for_current_ocp_version(), "obc")
        self.add_capacity_ui_loc = self.deep_get(
            locators_for_current_ocp_version(), "add_capacity"
        )
        self.topology_loc = self.deep_get(
            locators_for_current_ocp_version(), "topology"
        )
        self.external_systems = self.deep_get(
            locators_for_current_ocp_version(), "external_systems"
        )
        self.storage_clients_loc = self.deep_get(
            locators_for_current_ocp_version(), "storage"
        )
        self.alerting_loc = self.deep_get(
            locators_for_current_ocp_version(), "alerting"
        )
        self.bucket_tab = self.deep_get(
            locators_for_current_ocp_version(), "bucket_tab"
        )
        self.s3_vector_loc = self.deep_get(
            locators_for_current_ocp_version(), "s3_vector_tab"
        )
        self.data_foundation_overview = self.deep_get(
            locators_for_current_ocp_version(), "data_foundation_overview"
        )
        self.attach_storage_loc = self.deep_get(
            locators_for_current_ocp_version(), "attach_storage"
        )
        self.autoscaling_loc = self.deep_get(
            locators_for_current_ocp_version(), "autoscaling"
        )
        self.vm_loc = self.deep_get(
            locators_for_current_ocp_version(), "virtualmachine"
        )
        self.fusion_access_storage_cluster = self.deep_get(
            locators_for_current_ocp_version(), "fusion_access_storage_cluster"
        )
        self.configure_performance_loc = self.deep_get(
            locators_for_current_ocp_version(), "configure_performance"
        )
        self.storage_cluster_loc = self.deep_get(
            locators_for_current_ocp_version(), "storage_cluster"
        )
        self.vac_loc = self.deep_get(
            locators_for_current_ocp_version(), "volume_attributes_class"
        )
        self._locator_fallback = None

    @property
    def locator_fallback(self):
        if self._locator_fallback is None:

            self._locator_fallback = LocatorFallback(self.driver)
        return self._locator_fallback

    def __repr__(self):
        return f"{self.__class__.__name__} Web Page"

    @classmethod
    def deep_get(cls, dictionary, *keys):
        return reduce(lambda d, key: d.get(key) if d else None, keys, dictionary)

    def do_click(
        self,
        locator,
        timeout=30,
        enable_screenshot=False,
        copy_dom=False,
        avoid_stale=False,
        use_fallback=True,
    ):
        """
        Click on Button/link on OpenShift Console

        locator (tuple): (GUI element needs to operate on (str), type (By))
        timeout (int): Looks for a web element repeatedly until timeout (sec) happens.
        enable_screenshot (bool): take screenshot
        copy_dom (bool): copy page source of the webpage
        avoid_stale (bool): if got StaleElementReferenceException, caused by reference to stale, cached element,
        refresh the page once and try click again
        * don't use when refreshed page expected to be different from initial page, or loose input values
        use_fallback (bool): if True, attempt AI locator fallback on TimeoutException
        """

        def _do_click(_locator, _timeout=30, _enable_screenshot=False, _copy_dom=False):
            # wait for page fully loaded only if an element was not located
            # prevents needless waiting and frequent crushes on ODF Overview page,
            # when metrics and alerts frequently updated
            if not self.get_elements(_locator):
                self.page_has_loaded()
            screenshot = (
                ocsci_config.UI_SELENIUM.get("screenshot") and enable_screenshot
            )
            date_time = datetime.datetime.now().strftime("%Y-%m-%dT%H-%M-%S.%f")
            if screenshot:
                self.take_screenshot(f"{type(self).__name__}-{date_time}")
            if _copy_dom:
                self.copy_dom(f"{type(self).__name__}-{date_time}")

            wait = WebDriverWait(self.driver, timeout)
            try:
                element = wait.until(
                    ec.element_to_be_clickable((locator[1], locator[0]))
                )
                element.click()
            except TimeoutException as e:
                self.take_screenshot(f"{type(self).__name__}-{date_time}")
                self.copy_dom(f"{type(self).__name__}-{date_time}")
                logger.error(e)
                if use_fallback:
                    new_locator = self.locator_fallback.attempt_fallback(
                        locator, "click", stack_trace=traceback.format_exc()
                    )
                    if new_locator:
                        element = WebDriverWait(self.driver, timeout).until(
                            ec.element_to_be_clickable((new_locator[1], new_locator[0]))
                        )
                        element.click()
                        return
                raise TimeoutException(
                    f"Failed to find the element ({locator[1]},{locator[0]})"
                )

        try:
            _do_click(locator, timeout, enable_screenshot, copy_dom)
        except StaleElementReferenceException:
            if avoid_stale:
                logger.info("Refresh page to avoid reference to a stale element")
                self.driver.refresh()
                _do_click(locator, timeout, enable_screenshot, copy_dom)
            else:
                raise
        except ElementClickInterceptedException:
            # appears due to JS graphics on the page: one element overlapping another, or dynamic graphics in progress
            logger.info("ElementClickInterceptedException, try click again")
            take_screenshot("ElementClickInterceptedException")
            self.copy_dom()
            time.sleep(5)
            _do_click(locator, timeout, enable_screenshot, copy_dom)

    def click_with_script(self, locator):
        """
        Click a web element using JavaScript dispatchEvent instead of Selenium's
        native coordinate-based click. Use as a fallback when ElementClickInterceptedException
        occurs because an overlay covers the element's click coordinates (e.g. SVG nodes
        in the ODF Topology view that are positioned outside the scrollable content area).

        Args:
            locator (tuple): (selector string, By type) identifying the element to click.
        """
        element = self.driver.find_element(locator[1], locator[0])
        self.driver.execute_script(
            "arguments[0].dispatchEvent("
            "new MouseEvent('click', {bubbles: true, cancelable: true, view: window})"
            ")",
            element,
        )

    def do_click_by_id(self, id, timeout=30):
        return self.do_click((id, By.ID), timeout)

    def do_click_by_xpath(self, xpath, timeout=30):
        """
        Function to click on a web element using XPATH
        Args:
            xpath (str): xpath to interact with web element
            timeout (int): timeout until which an exception won't be raised

        Returns:
                Clicks on the web element found

        """
        return self.do_click((xpath, By.XPATH), timeout)

    def find_an_element_by_xpath(self, locator):
        """
        Function to find an element using xpath

        Args:
            locator (str): locator of the element to be found

        Returns:
            an object of the type WebElement

        """
        element = self.driver.find_element(By.XPATH, locator)
        return element

    def do_send_keys(self, locator, text, timeout=30):
        """
        Send text to element on OpenShift Console

        locator (tuple): (GUI element needs to operate on (str), type (By))
        text (str): Send text to element
        timeout (int): Looks for a web element repeatedly until timeout (sec) happens.

        """
        # wait for page fully loaded only if an element was not located
        # prevents needless waiting and frequent crushes on ODF Overview page,
        # when metrics and alerts frequently updated
        if not self.get_elements(locator):
            self.page_has_loaded()
        wait = WebDriverWait(self.driver, timeout)
        try:
            if (
                version.get_semantic_version(get_ocp_version(), True)
                <= version.VERSION_4_11
            ):
                element = wait.until(
                    ec.presence_of_element_located((locator[1], locator[0]))
                )
            else:
                element = wait.until(
                    ec.visibility_of_element_located((locator[1], locator[0]))
                )
            element.send_keys(text)
        except TimeoutException as e:
            self.take_screenshot()
            self.copy_dom()
            logger.error(e)
            new_locator = self.locator_fallback.attempt_fallback(
                locator, "send_keys", stack_trace=traceback.format_exc()
            )
            if new_locator:
                element = WebDriverWait(self.driver, timeout).until(
                    ec.visibility_of_element_located((new_locator[1], new_locator[0]))
                )
                element.send_keys(text)
                return element
            raise TimeoutException(
                f"Failed to find the element ({locator[1]},{locator[0]})"
            )
        return element

    def is_expanded(self, locator, timeout=30):
        """
        Check whether an element is in an expanded or collapsed state

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By))
            timeout (int): Looks for a web element repeatedly until timeout (sec) happens.

        return:
            bool: True if element expanded, False otherwise

        """
        wait = WebDriverWait(self.driver, timeout)
        try:
            element = wait.until(ec.element_to_be_clickable((locator[1], locator[0])))
        except TimeoutException:
            # element_to_be_clickable() doesn't work as expected so just to harden
            # we are using presence_of_element_located
            element = wait.until(
                ec.presence_of_element_located((locator[1], locator[0]))
            )
        return True if element.get_attribute("aria-expanded") == "true" else False

    def choose_expanded_mode(self, mode, locator):
        """
        Select the element mode (expanded or collapsed)

        mode (bool): True if element expended, False otherwise
        locator (tuple): (GUI element needs to operate on (str), type (By))

        """
        current_mode = self.is_expanded(locator=locator, timeout=180)
        if mode != current_mode:
            self.do_click(locator=locator, enable_screenshot=False)

    def get_checkbox_status(
        self, locator, timeout=30, *, wait_for_clickable=True, expected_state=None
    ):
        """
        Checkbox Status

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By))
            timeout (int): Looks for a web element repeatedly until timeout (sec) happens.
            wait_for_clickable (bool): When True wait for element to be clickable; otherwise wait for presence.
            expected_state (bool | None): When provided, wait for checkbox selection state to match before returning.

        return:
            bool: True if element is selected, False otherwise

        """
        wait = WebDriverWait(self.driver, timeout)
        by, value = locator[1], locator[0]

        if expected_state is not None:
            wait.until(
                ec.element_located_selection_state_to_be((by, value), expected_state)
            )

        if wait_for_clickable:
            try:
                element = wait.until(ec.element_to_be_clickable((by, value)))
            except TimeoutException:
                element = wait.until(ec.presence_of_element_located((by, value)))
        else:
            element = wait.until(ec.presence_of_element_located((by, value)))

        return element.is_selected()

    def select_checkbox_status(self, status, locator):
        """
        Select checkbox status (enable or disable)

        status (bool): True if checkbox enable, False otherwise
        locator (tuple): (GUI element needs to operate on (str), type (By))

        """
        current_status = self.get_checkbox_status(locator=locator)
        if status != current_status:
            self.do_click(locator=locator)

    def check_element_text(self, expected_text, element="*", take_screenshot=False):
        """
        Check if the text matches the expected text.

        Args:
            expected_text (string): The expected text.
            element (str): element
            take_screenshot (bool): if screenshot should be taken

        return:
            bool: True if the text matches the expected text, False otherwise

        """
        if take_screenshot:
            self.take_screenshot()
        element_list = self.driver.find_elements(
            By.XPATH, f"//{element}[contains(text(), '{expected_text}')]"
        )
        return len(element_list) > 0

    def check_number_occurrences_text(self, expected_text, number, element="*"):
        """
        The number of times the string appears on the web page

        Args:
            expected_text (string): The expected text.
            number (int): The number of times the string appears on the web page

        return:
            bool: True if the text matches the expected text, False otherwise

        """
        element_list = self.driver.find_elements(
            By.XPATH, f"//{element}[contains(text(), '{expected_text}')]"
        )
        return len(element_list) == number

    def get_element_text(self, locator):
        """
        Get the inner text of an element in locator.

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By)).

        Return:
            str: The text captured.
        """
        try:
            return self.driver.find_element(by=locator[1], value=locator[0]).text
        except NoSuchElementException as e:
            logger.error(e)
            new_locator = self.locator_fallback.attempt_fallback(
                locator, "get_text", stack_trace=traceback.format_exc()
            )
            if new_locator:
                return self.driver.find_element(
                    by=new_locator[1], value=new_locator[0]
                ).text
            raise

    def get_toast_alert_text(self, expected_text, timeout=8):
        """
        Wait for the toast alert whose title contains expected_text and read
        its title and description from that same toast.

        The title is matched on its own. A toast that only shares the
        description is not selected.

        Args:
            expected_text (str): Text expected in the toast title.
            timeout (int): Seconds to wait for the toast.

        Returns:
            tuple: Toast title and description. Both are empty when the toast
                is not found.

        """
        logger.info(f"Wait for toast containing '{expected_text}'")
        # Toasts are short-lived (~8s) and the page often reloads underneath them
        # after an action, which re-mounts the toast node. A multi-step Selenium
        # read (match -> read title -> read description) can hit the element mid
        # re-render and raise StaleElementReferenceException. Read the toast in a
        # single, atomic execute_script instead: it returns textContent directly,
        # so there is no element to go stale, and it is fast even during churn.
        group_sel = self.generic_locators["toast_alert_group"][0]
        alert_sel = self.generic_locators["toast_alert"][0]
        title_sel = self.generic_locators["toast_alert_title"][0]
        description_sel = self.generic_locators["toast_alert_description"][0]
        read_toast_js = """
            const expected = arguments[0];
            const groups = document.querySelectorAll(arguments[1]);
            for (const group of groups) {
                const alerts = group.querySelectorAll(arguments[2]);
                for (const alert of alerts) {
                    const titleEl = alert.querySelector(arguments[3]);
                    if (titleEl && titleEl.textContent.includes(expected)) {
                        const descEl = alert.querySelector(arguments[4]);
                        return [
                            titleEl.textContent.trim(),
                            descEl ? descEl.textContent.trim() : "",
                        ];
                    }
                }
            }
            return null;
        """

        def _read(driver):
            return driver.execute_script(
                read_toast_js,
                expected_text,
                group_sel,
                alert_sel,
                title_sel,
                description_sel,
            )

        try:
            title, description = WebDriverWait(
                self.driver, timeout, poll_frequency=0.3
            ).until(_read)
        except TimeoutException:
            screenshot_name = (
                "toast_not_found_" + expected_text.replace(" ", "_").lower()
            )
            self.take_screenshot(screenshot_name)
            copy_dom(screenshot_name)
            logger.warning(f"Toast containing '{expected_text}' was not found")
            return "", ""

        logger.info(f"Toast captured. Title: '{title}', description: '{description}'")
        return title, description

    def get_elements(self, locator):
        """
        Get an elements list. Useful to count number of elements presented on page, etc.

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By)).

        Return:
            list: The list of WebElements
        """
        return self.driver.find_elements(by=locator[1], value=locator[0])

    def wait_for_elements(self, locator, timeout=60, sleep=3):
        """
        Poll until elements matching the locator are present, tolerating absence.

        This polls ``get_elements`` (which does not wait) rather than
        ``wait_for_element_to_be_visible`` so the AI locator fallback is not
        triggered for checks that may legitimately find nothing.

        Args:
            locator (tuple): (selector, By) to look for.
            timeout (int): how long to poll before giving up.
            sleep (int): seconds between polls.

        Returns:
            list: matching web elements, or an empty list if none appear in time.
        """
        try:
            for elements in TimeoutSampler(
                timeout=timeout, sleep=sleep, func=self.get_elements, locator=locator
            ):
                if elements:
                    logger.debug(
                        f"Found {len(elements)} element(s) for locator {locator}"
                    )
                    return elements
        except TimeoutExpiredError:
            logger.warning(f"No elements found for locator {locator} in {timeout}s")
        return []

    def wait_for_element_to_be_visible(
        self, locator, timeout=30, ignored_exceptions=None
    ):
        """
        Wait for element to be visible. Use when Web element is not have to be clickable (icons, disabled btns, etc.)
        Method does not fail when Web element not found.
        Example: WebDriverWait(driver, 30, 1, (ElementNotVisibleException)

        Args:
             locator (tuple): (GUI element needs to operate on (str), type (By)).
             timeout (int): Looks for a web element until timeout (sec) occurs
             ignored_exceptions (Exception or tuple): exceptions to ignore during the wait.
        """
        wait = WebDriverWait(
            self.driver, timeout, ignored_exceptions=ignored_exceptions
        )
        try:
            return wait.until(
                ec.visibility_of_element_located((locator[1], locator[0]))
            )
        except TimeoutException as e:
            logger.error(e)
            new_locator = self.locator_fallback.attempt_fallback(
                locator, "wait_visible", stack_trace=traceback.format_exc()
            )
            if new_locator:
                return WebDriverWait(self.driver, min(timeout, 10)).until(
                    ec.visibility_of_element_located((new_locator[1], new_locator[0]))
                )
            raise

    def wait_for_element_to_be_present(
        self, locator, timeout=30, ignored_exceptions=None
    ):
        """
        Wait for element to be present. Use when Web element should be present, but may be placed above another element
        on the z-layer
        Method does not fail when Web element not found
        Example: WebDriverWait(driver, 30, 1, (ElementNotVisibleException)

        Args:
             locator (tuple): (GUI element needs to operate on (str), type (By)).
             timeout (int): Looks for a web element until timeout (sec) occurs
             ignored_exceptions (Exception or tuple): exceptions to ignore during the wait.
        """
        wait = WebDriverWait(
            self.driver, timeout, ignored_exceptions=ignored_exceptions
        )
        try:
            return wait.until(ec.presence_of_element_located((locator[1], locator[0])))
        except TimeoutException as e:
            logger.error(e)
            new_locator = self.locator_fallback.attempt_fallback(
                locator, "wait_present", stack_trace=traceback.format_exc()
            )
            if new_locator:
                return WebDriverWait(self.driver, min(timeout, 10)).until(
                    ec.presence_of_element_located((new_locator[1], new_locator[0]))
                )
            raise

    def get_element_attribute(self, locator, attribute, safe: bool = False):
        """
        Get attribute from WebElement

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By)).
            attribute (str): the value of this attribute will be extracted from WebElement
            safe(bool): if True exception will not raise when element not found. Default option - not safe

        Returns:
            str: value of the attribute of requested and found WebElement
        """
        web_elements = self.get_elements(locator)
        if safe:
            if not len(web_elements):
                return
        return web_elements[0].get_attribute(attribute)

    def wait_for_element_attribute(
        self, locator, attribute, attribute_value, timeout, sleep
    ):
        """
        Method to wait attribute have specific value. Fails the test if attribure value not equal to expected
        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By)).
            attribute (str): the value of this attribute will be extracted from WebElement
            attribute_value (str): the value attribute (can be None as well)
            timeout (int): timeout in seconds
            sleep (int): sleep interval in seconds
        """
        for sample in TimeoutSampler(
            timeout=timeout,
            sleep=sleep,
            func=self.get_element_attribute,
            locator=locator,
            attribute=attribute,
            safe=True,
        ):
            if sample == attribute_value:
                break

    def page_has_loaded(
        self, retries=5, sleep_time=2, module_loc=("html", By.TAG_NAME)
    ):
        """
        Waits for page to completely load by comparing current page hash values.
        Not suitable for pages that use frequent dynamically content (less than sleep_time)

        Args:
            retries (int): How much time in sleep_time to wait for page to load
            sleep_time (int): Time to wait between every pool of dom hash
            module_loc (tuple): locator of the module of the page awaited to be loaded
        """

        # IndexError when dom is empty due to page not loaded yet
        @retry((TimeoutException, IndexError))
        def get_page_hash():
            """
            Get dom html hash
            """
            self.check_element_presence(module_loc[::-1])
            dom = self.get_element_attribute(module_loc, "innerHTML")
            dom_hash = hash(dom.encode("utf-8"))
            return dom_hash

        page_hash = "empty"
        page_hash_new = ""

        # comparing old and new page DOM hash together to verify the page is fully loaded
        retry_counter = 0
        while page_hash != page_hash_new:
            if retry_counter > 0:
                logger.info(f"page not loaded yet: {self.driver.current_url}")
            retry_counter += 1
            page_hash = get_page_hash()
            time.sleep(sleep_time)
            page_hash_new = get_page_hash()
            if retry_counter == retries:
                logger.error(
                    f"Current URL did not finish loading in {retries * sleep_time}"
                )
                self.take_screenshot()
                return
        logger.info(f"page loaded: {self.driver.current_url}")

    def refresh_page(self):
        """
        Refresh Web Page

        """
        self.driver.refresh()

    @contextmanager
    def run_in_new_tab(self, locator, timeout=15):
        """
        Click a locator that opens a new browser tab, switch to it, and
        guarantee cleanup on exit.

        Usage::

            with self.run_in_new_tab(some_locator):
                content = self.driver.find_element(By.TAG_NAME, "pre").text

        Args:
            locator: Selenium locator tuple that triggers a new tab on click.
            timeout (int): Seconds to wait for the new tab to appear.

        Yields:
            The WebDriver instance, now focused on the new tab.

        Raises:
            TimeoutException: If no new tab opens within ``timeout`` seconds.

        """
        driver = SeleniumDriver()
        parent_handle = driver.current_window_handle
        original_handles = set(driver.window_handles)

        self.do_click(locator, enable_screenshot=True)

        try:
            WebDriverWait(driver, timeout).until(
                lambda d: len(d.window_handles) > len(original_handles)
            )
        except TimeoutException as err:
            raise TimeoutException(
                f"No new tab opened within {timeout}s after clicking {locator}"
            ) from err

        new_handle = (set(driver.window_handles) - original_handles).pop()
        driver.switch_to.window(new_handle)
        try:
            yield driver
        finally:
            if new_handle in driver.window_handles:
                driver.switch_to.window(new_handle)
                driver.close()
            driver.switch_to.window(parent_handle)

    def navigate_backward(self):
        """
        Navigate to a previous Web Page

        """
        self.driver.back()

    def scroll_into_view(self, locator):
        """
        Scroll element into view

        """
        actions = ActionChains(self.driver)
        element = self.driver.find_element(locator[1], locator[0])
        actions.move_to_element(element).perform()

    def take_screenshot(self, name_suffix: str = ""):
        """
        Take screenshot using python code

        """
        take_screenshot(
            screenshots_folder=self.screenshots_folder, name_suffix=name_suffix
        )

    def take_screenshot_for_llm(self, name_suffix="", region=None):
        """
        Takes a screenshot for LLM-based UI analysis and returns the file path.

        This base implementation captures a single viewport screenshot. Subclasses
        that operate on scrollable panels (e.g. TopologySidebar) should override
        this method to capture additional screenshots after scrolling, so the LLM
        receives the full content of the panel.

        The window is temporarily resized to the resolution configured in
        ``UI_SELENIUM.llm_screenshot_resolution`` (default ``"1920,1400"``)
        before the screenshot and restored afterwards so that the LLM always
        receives a consistent, high-resolution image regardless of the current
        browser window size.

        Args:
            name_suffix (str): Optional suffix for the screenshot filename.
            region (str): Optional region to crop. ``"right_side"`` keeps the
                right half, ``"left_side"`` keeps the left half. ``None`` keeps
                the full viewport.

        Returns:
            list: List of absolute paths to the saved screenshot files.
        """
        driver = SeleniumDriver()
        original_size = driver.get_window_size()
        llm_res = ocsci_config.UI_SELENIUM.get("llm_screenshot_resolution", "1920,1400")
        llm_w, llm_h = (int(v) for v in llm_res.split(","))
        driver.set_window_size(llm_w, llm_h)
        time.sleep(0.5)

        try:
            suffix = f"{name_suffix}_llm" if name_suffix else "llm"
            take_screenshot(
                screenshots_folder=self.screenshots_folder, name_suffix=suffix
            )
            screenshots = sorted(Path(self.screenshots_folder).glob("*.png"))
            path = str(screenshots[-1])
            if region:
                _crop_screenshot(path, region)
            return [path]
        finally:
            driver.set_window_size(original_size["width"], original_size["height"])
            time.sleep(0.3)

    def copy_dom(self, name_suffix: str = ""):
        """
        Get page source of the webpage

        """
        copy_dom(dom_folder=self.dom_folder, name_suffix=name_suffix)

    def do_clear(self, locator, timeout=30):
        """
        Clear the existing text from UI

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By))
            timeout (int): Looks for a web element until timeout (sec) occurs

        """
        wait = WebDriverWait(self.driver, timeout)
        try:
            element = wait.until(ec.element_to_be_clickable((locator[1], locator[0])))
            element.clear()
        except TimeoutException as e:
            logger.error(e)
            new_locator = self.locator_fallback.attempt_fallback(
                locator, "clear", stack_trace=traceback.format_exc()
            )
            if new_locator:
                element = WebDriverWait(self.driver, timeout).until(
                    ec.element_to_be_clickable((new_locator[1], new_locator[0]))
                )
                element.clear()
                return
            raise

    def clear_with_ctrl_a_del(self, locator, timeout=30):
        """
        Clear the existing text using CTRL + a and then Del keys,
        as on some elements .clear() function doesn't always work correctly.

        """
        wait = WebDriverWait(self.driver, timeout)
        element = wait.until(ec.element_to_be_clickable((locator[1], locator[0])))
        element.send_keys(Keys.CONTROL, "a")
        element.send_keys(Keys.DELETE)

    def wait_until_expected_text_is_found(
        self, locator, expected_text, timeout=60, use_fallback=True
    ):
        """
        Method to wait for a expected text to appear on the UI (use of explicit wait type),
        this method is helpful in working with elements which appear on completion of certain action and
        ignores all the listed exceptions for the given timeout.

        Args:
            locator (tuple): (GUI element needs to operate on (str), type (By))
            expected_text (str): Text which needs to be searched on UI
            timeout (int): Looks for a web element repeatedly until timeout (sec) occurs
            use_fallback (bool): If True, attempt AI locator fallback on TimeoutException.
                Set to False when this method is used as a probe/detection call where a
                timeout is the expected "not found" outcome — avoids spurious fallback
                activation noise in the logs.

        Returns:
            bool: Returns True if the expected element text is found, False otherwise

        """
        wait = WebDriverWait(
            self.driver,
            timeout=timeout,
            poll_frequency=1,
        )
        try:
            wait.until(
                ec.text_to_be_present_in_element(
                    (locator[1], locator[0]), expected_text
                )
            )
            return True
        except TimeoutException:
            self.take_screenshot()
            logger.warning(
                f"Locator {locator[1]} {locator[0]} did not find text {expected_text}"
            )
            if use_fallback:
                new_locator = self.locator_fallback.attempt_fallback(
                    locator, "wait_text", stack_trace=traceback.format_exc()
                )
                if new_locator:
                    try:
                        WebDriverWait(self.driver, min(timeout, 10)).until(
                            ec.text_to_be_present_in_element(
                                (new_locator[1], new_locator[0]), expected_text
                            )
                        )
                        return True
                    except TimeoutException:
                        pass
            return False

    def check_element_presence(self, locator, timeout=5, use_fallback=True):
        """
        Check if an web element is present on the web console or not.

        Args:
             locator (tuple): (GUI element needs to operate on (str), type (By))
             timeout (int): Looks for a web element repeatedly until timeout (sec) occurs
             use_fallback (bool): When False, skip the AI locator fallback entirely.
                 Set to False when this method is used as an optional probe (e.g. checking
                 whether an optional modal is present) — the element is not expected to
                 always exist and firing the AI fallback on every miss wastes minutes.

        Returns:
            bool: True if the element is found, returns False otherwise

        """
        try:
            ignored_exceptions = (
                NoSuchElementException,
                StaleElementReferenceException,
            )
            wait = WebDriverWait(
                self.driver,
                timeout=timeout,
                ignored_exceptions=ignored_exceptions,
                poll_frequency=1,
            )
            wait.until(ec.presence_of_element_located(locator))
            return True
        except (NoSuchElementException, StaleElementReferenceException):
            logger.error("Expected element not found on UI")
            self.take_screenshot()
            if not use_fallback:
                return False
            # locator here is (By, value) — reverse for fallback which expects (value, By)
            new_locator = self.locator_fallback.attempt_fallback(
                (locator[1], locator[0]),
                "check_presence",
                stack_trace=traceback.format_exc(),
            )
            if new_locator:
                try:
                    WebDriverWait(self.driver, min(timeout, 10)).until(
                        ec.presence_of_element_located((new_locator[1], new_locator[0]))
                    )
                    return True
                except (TimeoutException, NoSuchElementException):
                    pass
            return False
        except TimeoutException:
            logger.error(f"Timedout while waiting for element with {locator}")
            self.take_screenshot()
            if not use_fallback:
                return False
            # locator here is (By, value) — reverse for fallback which expects (value, By)
            new_locator = self.locator_fallback.attempt_fallback(
                (locator[1], locator[0]),
                "check_presence",
                stack_trace=traceback.format_exc(),
            )
            if new_locator:
                try:
                    WebDriverWait(self.driver, min(timeout, 10)).until(
                        ec.presence_of_element_located((new_locator[1], new_locator[0]))
                    )
                    return True
                except (TimeoutException, NoSuchElementException):
                    pass
            return False

    def wait_for_endswith_url(self, endswith, timeout=60):
        """
        Wait for endswith url to load

        Args:
            endswith (string): url endswith string for which we need to wait
            timeout (int): Timeout in seconds

        """
        wait = WebDriverWait(self.driver, timeout=timeout)
        wait.until(ec.url_matches(endswith))

    def clear_input_gradually(self, locator):
        """
        Clean input field by gradually deleting characters one by one.
        This way we avoid common automation issue when input field is not cleared.

        Returns:
            bool: True if the input element is successfully cleared, False otherwise.
        """
        wait_for_element_to_be_visible(locator, 30)
        elements = self.get_elements(locator)
        input_el = elements[0]
        input_len = len(str(input_el.get_attribute("value")))

        # timeout in seconds will be equal to a number of symbols to be removed, but not less than 30s
        timeout = input_len if input_len > 30 else 30
        timeout = time.time() + timeout
        if len(elements):
            while len(str(input_el.get_attribute("value"))) != 0:
                if time.time() < timeout:
                    # to remove text from the input independently where the caret is use both delete and backspace
                    input_el.send_keys(Keys.BACKSPACE, Keys.DELETE)
                    time.sleep(0.05)
                else:
                    raise TimeoutException("time to clear input os out")
        else:
            logger.error("test input locator not found")
            return False
        return True


def screenshot_dom_location(type_loc="screenshot"):
    """
    Get the location for copy DOM/screenshot

    Args:
        type_loc (str): if type_loc is "screenshot" the location for copy screeenshot else DOM

    """
    base_ui_logs_dir = os.path.join(
        os.path.expanduser(ocsci_config.RUN["log_dir"]),
        f"ui_logs_dir_{ocsci_config.RUN['run_id']}",
    )
    logger.info(f"UI logs directory function {base_ui_logs_dir}")
    if type_loc == "screenshot":
        return os.path.join(
            base_ui_logs_dir,
            "screenshots_ui",
            get_current_test_name(),
        )
    else:
        return os.path.join(
            base_ui_logs_dir,
            "dom",
            get_current_test_name(),
        )


def copy_dom(name_suffix: str = "", dom_folder=None):
    """
    Copy DOM using python code

    Args:
        name_suffix (str): name suffix, will be added before extension. Optional argument
        dom_folder (str): path to folder where dom text file will be saved
    """
    if dom_folder is None:
        dom_folder = screenshot_dom_location(type_loc="dom")
    if not os.path.isdir(dom_folder):
        Path(dom_folder).mkdir(parents=True, exist_ok=True)
    time.sleep(1)
    if name_suffix:
        name_suffix = f"_{name_suffix}"
    filename = os.path.join(
        dom_folder,
        f"{datetime.datetime.now().strftime('%Y-%m-%dT%H-%M-%S.%f')}{name_suffix}_DOM.html",
    )
    logger.info(f"Copy DOM file: {filename}")
    html = SeleniumDriver().page_source
    with open(filename, "w") as f:
        f.write(html)
    time.sleep(0.5)


def take_screenshot(name_suffix: str = "", screenshots_folder=None):
    """
    Take screenshot using python code

    Args:
        name_suffix (str): name suffix, will be added before extension. Optional argument
        screenshots_folder (str): path to folder where screenshot will be saved
    """
    if screenshots_folder is None:
        screenshots_folder = screenshot_dom_location(type_loc="screenshot")
    if not os.path.isdir(screenshots_folder):
        Path(screenshots_folder).mkdir(parents=True, exist_ok=True)
    time.sleep(1)
    if name_suffix:
        name_suffix = f"_{name_suffix}"
    filename = os.path.join(
        screenshots_folder,
        f"{datetime.datetime.now().strftime('%Y-%m-%dT%H-%M-%S.%f')}{name_suffix}.png",
    )
    logger.debug(f"Creating screenshot: {filename}")
    SeleniumDriver().save_screenshot(filename)
    time.sleep(0.5)


def _crop_screenshot(path, region):
    """
    Crops a screenshot in-place to the specified region using the browser
    Canvas API so no external image library is required.

    Args:
        path (str): Absolute path to the PNG file.
        region (str): ``"right_side"`` or ``"left_side"``.
    """
    import base64

    if region not in ("right_side", "left_side"):
        logger.warning(f"Unknown region '{region}', keeping full screenshot")
        return

    with open(path, "rb") as fh:
        img_b64 = base64.b64encode(fh.read()).decode()

    js = """
    var region = arguments[0];
    var imgData = arguments[1];
    var callback = arguments[arguments.length - 1];
    var img = new Image();
    img.onload = function() {
        var canvas = document.createElement('canvas');
        var w = img.width, h = img.height;
        var sx = 0, sw = w;
        if (region === 'right_side') { sx = Math.floor(w / 2); sw = w - sx; }
        else if (region === 'left_side') { sw = Math.floor(w / 2); }
        canvas.width = sw;
        canvas.height = h;
        canvas.getContext('2d').drawImage(img, sx, 0, sw, h, 0, 0, sw, h);
        callback(canvas.toDataURL('image/png').split(',')[1]);
    };
    img.src = 'data:image/png;base64,' + imgData;
    """
    cropped_b64 = SeleniumDriver().execute_async_script(js, region, img_b64)
    with open(path, "wb") as fh:
        fh.write(base64.b64decode(cropped_b64))
    logger.info(f"Cropped screenshot to '{region}': {path}")


def garbage_collector_webdriver():
    """
    Garbage Collector for webdriver objs

    """
    collected_objs = gc.get_objects()
    for obj in collected_objs:
        if str(type(obj)) == constants.WEB_DRIVER_CHROME_OBJ_TYPE:
            try:
                logger.debug(
                    f"garbage collector to quit webdriver session id {obj.session_id}"
                )
                obj.quit()
                SeleniumDriver.remove_instance()
            except WebDriverException as e:
                logger.error(e)


class SeleniumDriver(WebDriver):

    # noinspection PyUnresolvedReferences
    def __new__(cls):
        if not hasattr(cls, "instance") or not hasattr(cls.instance, "driver"):
            logger.debug("Creating instance of Selenium Driver")
            cls.instance = super(SeleniumDriver, cls).__new__(cls)
            cls.instance.driver = cls._set_driver()
        else:
            logger.debug(
                "SeleniumDriver instance already exists, driver created earlier"
            )
        return cls.instance.driver

    @classmethod
    def _set_driver(cls) -> WebDriver:
        browser = ocsci_config.UI_SELENIUM.get("browser_type")
        if browser == "chrome":
            logger.info("chrome browser")
            chrome_options = Options()

            ignore_ssl = ocsci_config.UI_SELENIUM.get("ignore_ssl")
            if ignore_ssl:
                chrome_options.add_argument("--ignore-ssl-errors=yes")
                chrome_options.add_argument("--ignore-certificate-errors")
                chrome_options.add_argument("--allow-insecure-localhost")
                if config.ENV_DATA.get("import_clusters_to_acm"):
                    # Dev shm should be disabled when sending big amonut characters,
                    # like the cert sections of a kubeconfig
                    chrome_options.add_argument("--disable-dev-shm-usage")
                capabilities = chrome_options.to_capabilities()
                capabilities["acceptInsecureCerts"] = True

            # headless browsers are web browsers without a GUI
            headless = ocsci_config.UI_SELENIUM.get("headless")
            if headless:
                chrome_options.add_argument("--headless=new")
                chrome_options.add_argument("--window-size=1920,1400")
                chrome_options.add_argument("--force-device-scale-factor=1")
                # Required for Chrome 137+ stability in CI/containerized environments
                chrome_options.add_argument("--disable-dev-shm-usage")
                chrome_options.add_argument("--no-sandbox")
                chrome_options.add_argument("--disable-gpu")
                chrome_options.add_argument("--disable-software-rasterizer")

            # use proxy server, if required
            if (
                config.DEPLOYMENT.get("proxy")
                or config.DEPLOYMENT.get("disconnected")
                or config.ENV_DATA.get("private_link")
                or config.DEPLOYMENT.get("ipv6")
            ) and config.ENV_DATA.get("client_http_proxy"):
                client_proxy = urlparse(config.ENV_DATA.get("client_http_proxy"))
                # there is a big difference between configuring not authenticated
                # and authenticated proxy server for Chrome:
                # * not authenticated proxy can be configured via --proxy-server
                #   command line parameter
                # * authenticated proxy have to be provided through customly
                #   created Extension and it doesn't work in headless mode!
                if not client_proxy.username:
                    # not authenticated proxy
                    logger.info(
                        f"Configuring not authenticated proxy ('{client_proxy.geturl()}') for browser"
                    )
                    chrome_options.add_argument(
                        f"--proxy-server={client_proxy.geturl()}"
                    )
                    chrome_options.add_argument(
                        f"--proxy-bypass-list={','.join(constants.NO_PROXY_LOCALHOST)}"
                    )
                elif not headless:
                    # authenticated proxy, not headless mode
                    # create Chrome extension with proxy settings
                    logger.info(
                        f"Configuring authenticated proxy ('{client_proxy.geturl()}') for browser"
                    )
                    _templating = Templating()
                    manifest_json = _templating.render_template(
                        constants.CHROME_PROXY_EXTENSION_MANIFEST_TEMPLATE, {}
                    )
                    background_js = _templating.render_template(
                        constants.CHROME_PROXY_EXTENSION_BACKGROUND_TEMPLATE,
                        {"proxy": client_proxy},
                    )
                    pluginfile = "/tmp/proxy_auth_plugin.zip"
                    with zipfile.ZipFile(pluginfile, "w") as zp:
                        zp.writestr("manifest.json", manifest_json)
                        zp.writestr("background.js", background_js)
                    chrome_options.add_extension(pluginfile)
                else:
                    # authenticated proxy, headless mode
                    logger.error(
                        "It is not possible to configure authenticated proxy "
                        f"('{client_proxy.geturl()}') for browser in headless mode"
                    )
                    raise NotSupportedProxyConfiguration(
                        "Unable to configure authenticated proxy in headless browser mode!"
                    )
            else:
                # Check for proxy configuration from config or environment variables
                # Config settings have higher precedence than environment variables
                http_proxy = (
                    config.ENV_DATA.get("http_proxy")
                    or os.getenv("HTTP_PROXY")
                    or os.getenv("http_proxy")
                )
                https_proxy = (
                    config.ENV_DATA.get("https_proxy")
                    or os.getenv("HTTPS_PROXY")
                    or os.getenv("https_proxy")
                )
                no_proxy = (
                    config.ENV_DATA.get("no_proxy")
                    or os.getenv("NO_PROXY")
                    or os.getenv("no_proxy")
                )

                if http_proxy or https_proxy:
                    # Use HTTPS proxy if available, otherwise HTTP proxy
                    proxy_server = https_proxy if https_proxy else http_proxy
                    logger.info(f"Configuring proxy ({proxy_server}) for browser")
                    chrome_options.add_argument(f"--proxy-server={proxy_server}")

                    # Configure proxy bypass list for local/cluster addresses
                    if no_proxy:
                        logger.info(f"Configuring proxy bypass list: {no_proxy}")
                        chrome_options.add_argument(f"--proxy-bypass-list={no_proxy}")
                else:
                    logger.info("No proxy configuration for browser")
                    # Bypass http_proxy/https_proxy env vars and connect directly to WebDriver
                    chrome_options.add_argument("--no-proxy-server")

            chrome_browser_type = ocsci_config.UI_SELENIUM.get("chrome_type")
            chrome_service = Service(
                ChromeDriverManager(chrome_type=chrome_browser_type).install()
            )
            driver = webdriver.Chrome(
                service=chrome_service,
                options=chrome_options,
            )

            # Chrome 137+ workaround: --window-size argument is ignored in headless mode
            # Set window size explicitly via Selenium API after driver creation
            if headless:
                initial_size = driver.get_window_size()
                logger.info(
                    f"Initial window size: {initial_size['width']}x{initial_size['height']}"
                )
                driver.set_window_size(1920, 1400)
                time.sleep(0.5)  # Give Chrome time to resize
                actual_size = driver.get_window_size()
                logger.info(
                    f"Window size after set_window_size: {actual_size['width']}x{actual_size['height']}"
                )

        else:
            raise ValueError(f"No Support on {browser}")
        return driver

    @classmethod
    def remove_instance(cls):
        if hasattr(cls, "instance"):
            delattr(cls, "instance")
        else:
            logger.info("SeleniumDriver instance attr not found")


def generate_otp_token(secret):
    """
    Generate OTP token for specific OTP secret

    Args:
        secret (string): OTP secret phrase

    Returns:
        str: OTP token

    """
    totp = pyotp.TOTP(secret)
    return totp.now()


@retry(
    exception_to_check=(TimeoutException, WebDriverException, AttributeError),
    tries=3,
    delay=3,
    backoff=2,
    func=garbage_collector_webdriver,
)
def login_ui(console_url=None, username=None, password=None, otp_secret=None, **kwargs):
    """
    Login to OpenShift Console

    Args:
        console_url (str): ocp console url
        username(str): User which is other than admin user,
        password(str): Password of user other than admin user
        otp_secret(str): Secret for OTP 2F authentication from which we generate token

    return:
        driver (Selenium WebDriver)

    """
    ibm_cloud_managed = (
        config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
        and config.ENV_DATA["deployment_type"] == "managed"
    )
    if ibm_cloud_managed:
        # Those data are required for UI testing for IBM Managed ROKS
        username = config.AUTH["ibmcloud"]["username"]
        password = config.AUTH["ibmcloud"]["password"]
        otp_secret = config.AUTH["ibmcloud"]["otp_secret"]
    default_console = False
    if not console_url:
        console_url = get_ocp_url()
        default_console = True
    logger.info("Get password of OCP console")
    if password is None:
        password = get_kubeadmin_password()
        password = password.rstrip()
    login_loc = locators_for_current_ocp_version()["login"]
    page_nav_loc = locators_for_current_ocp_version()["page"]
    driver = SeleniumDriver()
    # Skip maximize_window in headless mode - it resets window size and doesn't work properly
    if not ocsci_config.UI_SELENIUM.get("headless"):
        driver.maximize_window()
    driver.implicitly_wait(10)
    driver.get(console_url)
    # Validate proceeding to the login console before taking any action:
    proceed_to_login_console()
    if ibm_cloud_managed:
        username_el = wait_for_element_to_be_clickable(login_loc["username"], 60)
        username_el.send_keys(username)
        continue_login_el = wait_for_element_to_be_clickable(
            login_loc["continue_button"], 60
        )
        continue_login_el.click()
        try:
            WebDriverWait(driver, 10).until(
                ec.title_contains(login_loc["w3id_page_title"])
            )
            w3login_page = True
        except TimeoutException:
            w3login_page = False
        if w3login_page:
            wait_for_element_to_be_clickable(login_loc["w3id_credentials_signin"], 60)
            w3id_credentials_btn = driver.find_element(
                by=login_loc["w3id_credentials_signin"][1],
                value=login_loc["w3id_credentials_signin"][0],
            )
            w3id_credentials_btn.click()
            username_el = wait_for_element_to_be_clickable(
                login_loc["w3id_username"], 60
            )
            username_el.send_keys(username)
            password_el = wait_for_element_to_be_clickable(
                login_loc["w3id_password"], 60
            )
            password_el.send_keys(password)
            w3id_singin_el = wait_for_element_to_be_clickable(
                login_loc["w3id_singin"], 60
            )
            w3id_singin_el.click()
            time.sleep(5)
            try:
                WebDriverWait(driver, 10).until(
                    ec.title_contains(login_loc["w3id_page_title"])
                )
                w3id_2fa_otp_el = wait_for_element_to_be_clickable(
                    login_loc["w3id_2fa"], 60
                )
                w3id_2fa_otp_el.click()
                w3id_2fa_otp_input_el = wait_for_element_to_be_clickable(
                    login_loc["w3id_2fa_otp_input"], 60
                )
                w3id_2fa_otp_input_el.send_keys(generate_otp_token(otp_secret))
                w3id_2fa_otp_sumbit_btn = wait_for_element_to_be_clickable(
                    login_loc["w3id_2fa_otp_sumbit_btn"], 60
                )
                w3id_2fa_otp_sumbit_btn.click()
            except TimeoutException:
                # Sometimes the 2fa is not required, so we need to pass this
                pass

        else:
            password_el = wait_for_element_to_be_clickable(login_loc["password"], 60)
            password_el.send_keys(password)
            click_login_el = wait_for_element_to_be_clickable(
                login_loc["click_login"], 60
            )
            click_login_el.click()
            login_2fa_input_el = wait_for_element_to_be_clickable(
                login_loc["login_2fa_input"], 60
            )
            login_2fa_input_el.send_keys(generate_otp_token(otp_secret))
            login_2fa_submit_btn = wait_for_element_to_be_clickable(
                login_loc["w3id_2fa_otp_sumbit_btn"], 60
            )
            login_2fa_submit_btn.click()
        return driver

    try:
        wait = WebDriverWait(driver, 15)
        if username is not None:
            logger.info(f"Trying to log in as {username}")
            element = wait.until(
                ec.element_to_be_clickable(
                    (
                        login_loc["username_my_htpasswd"][1],
                        login_loc["username_my_htpasswd"][0],
                    )
                ),
                message="Title element containing text 'Log in with my_htpasswd' is not present",
            )
        else:
            logger.info("Trying to log in as kubeadmin")
            element = wait.until(
                ec.element_to_be_clickable(
                    (
                        login_loc["kubeadmin_login_approval"][1],
                        login_loc["kubeadmin_login_approval"][0],
                    )
                ),
                message="'Log in with kube:admin' text is not present",
            )
        element.click()
    except TimeoutException:
        take_screenshot("login")
        copy_dom("login")
        logger.warning(
            "Login with my_htpasswd or kube:admin text not found, trying to login"
        )

    username_el = wait_for_element_to_be_clickable(login_loc["username"], 60)
    if username is None:
        username = config.RUN["username"]
    username_el.send_keys(username)

    password_el = wait_for_element_to_be_clickable(login_loc["password"], 60)
    password_el.send_keys(password)

    logger.info("Username and password filled in, clicking Log in")
    # ROSA HCP uses the standard login button, not the 4.19+ co-login-button
    if config.ENV_DATA.get("platform", "").lower() == constants.ROSA_HCP_PLATFORM:
        click_login_locator = login_view["click_login"]
    else:
        click_login_locator = login_loc["click_login"]
    # Client clusters have OAuth-based login with different button structure
    is_client_cluster = (
        config.ENV_DATA.get("cluster_type", "").lower() == constants.HCI_CLIENT
    )
    if is_client_cluster:
        logger.info("Client cluster detected, using OAuth login button locator")
        login_client_oauth_loc = locators_for_current_ocp_version()[
            "login_client_oauth"
        ]
        confirm_login_el = wait_for_element_to_be_clickable(
            login_client_oauth_loc["click_login"], 60
        )
        confirm_login_el.click()
    else:
        confirm_login_el = wait_for_element_to_be_clickable(click_login_locator, 60)
        confirm_login_el.click()

    hci_platform_conf = (
        config.ENV_DATA["platform"].lower() in HCI_PROVIDER_CLIENT_PLATFORMS
    )

    def _skip_tour():
        # Skip tour if it appears, if not found, continue without clicking
        # we don't want to wait for Tour Guide more than 15 sec, because in most cases it will not be present
        if any(
            (driver.find_elements(*login_loc["skip_tour"][::-1]) or time.sleep(5))
            for _ in range(3)
        ):
            skip_tour_el = wait_for_element_to_be_clickable(login_loc["skip_tour"], 180)
            skip_tour_el.click()
        else:
            logger.info("Skip tour element not found. Continuing without clicking.")

    # Navigate to local cluster page only for provider clusters, not client clusters
    if hci_platform_conf and not is_client_cluster:
        dashboard_url = console_url + "/dashboards"
        # proceed to local-cluster page if not already there. The rule is always to start from the local-cluster page
        # when the hci platform is confirmed and proceed to the client if needed from within the test
        current_url = driver.current_url
        logger.info(f"Current url: {current_url}")
        if current_url != dashboard_url:
            # timeout is unusually high for different scenarios when default page is not loaded immediately
            logger.info("Navigate to 'Local Cluster' page")

            _skip_tour()

            navigate_to_local_cluster(
                acm_page=locators_for_current_ocp_version()["acm_page"], timeout=180
            )
            logger.info(
                f"'Local Cluster' page is loaded, current url: {driver.current_url}"
            )
        else:
            NotImplementedError(
                f"Platform {config.ENV_DATA['platform']} is not supported"
            )

    # Log in process needs to be retried if navigator sidebar is not visible
    if default_console is True:
        wait_for_element_to_be_visible(page_nav_loc["page_navigator_sidebar"], 180)

    _skip_tour()

    return driver


def close_browser():
    """
    Close Selenium WebDriver

    """
    logger.info("Close browser")
    total_cost = ocsci_config.UI_SELENIUM.get("llm_session_cost", 0.0)
    total_requests = ocsci_config.UI_SELENIUM.get("llm_session_requests", 0)
    fallback_cost = ocsci_config.UI_SELENIUM.get("ai_fallback_session_cost", 0.0)
    fallback_requests = ocsci_config.UI_SELENIUM.get("ai_fallback_session_requests", 0)
    other_cost = total_cost - fallback_cost
    other_requests = total_requests - fallback_requests
    if total_requests > 0:
        logger.info(
            "\n"
            "╔══════════════════════════════════════════════════════════════╗\n"
            "║                 LLM SESSION COST SUMMARY                     ║\n"
            "╚══════════════════════════════════════════════════════════════╝\n"
            f"  Total           : ${total_cost:.4f}  ({total_requests} requests)\n"
            f"  ├─ AI fallback  : ${fallback_cost:.4f}  ({fallback_requests} requests)\n"
            f"  └─ Other LLM    : ${other_cost:.4f}  ({other_requests} requests)"
        )
    try:
        take_screenshot("close_browser")
        copy_dom("close_browser")
        SeleniumDriver().quit()
    except InvalidSessionIdException:
        # when browser session is closed unexpectedly or session timeout occurs take_screenshot or copy_dom will fail
        logger.error("InvalidSessionIdException occurred")
        pass
    SeleniumDriver.remove_instance()
    time.sleep(10)
    garbage_collector_webdriver()


def logout_ui():
    """
    Logout from OpenShift Console via UI.

    Clicks the user dropdown menu in the masthead and selects 'Log out'.
    After logout, the browser remains open at the login page.

    Raises:
        TimeoutException: If user dropdown or logout button not found.

    """
    logger.info("Logging out from OpenShift Console")
    login_loc = locators_for_current_ocp_version()["login"]

    # Click user dropdown menu
    user_dropdown = wait_for_element_to_be_clickable(login_loc["user_dropdown"], 30)
    user_dropdown.click()

    # Click logout button
    logout_btn = wait_for_element_to_be_clickable(login_loc["logout_button"], 30)
    logout_btn.click()

    logger.info("Successfully logged out from OpenShift Console")


def proceed_to_login_console():
    """
    Proceed to the login console, if needed to confirm this action in a page that appears before.
    This is required to be as a solo function, because the driver initializes in the login_ui function.
    Function needs to be called just before login

    Returns:
        None

    """
    driver = SeleniumDriver()
    login_loc = locators_for_current_ocp_version()["login"]
    if driver.title == login_loc["pre_login_page_title"]:
        try:
            proceed_btn = wait_for_element_to_be_clickable(
                login_loc["proceed_to_login_btn"], 60
            )
            proceed_btn.click()
        except WebDriverException:
            take_screenshot("proceed_to_login_console_click")
            copy_dom("proceed_to_login_console_click")
            raise
        try:
            WebDriverWait(driver, 60).until(ec.title_is(login_loc["login_page_title"]))
        except TimeoutException:
            copy_dom("proceed_to_login_console")
            take_screenshot("proceed_to_login_console")
            raise


def accept_s3_endpoint_certificate(endpoint):
    """
    Navigate to the S3 endpoint to accept its self-signed certificate.

    The object browser UI makes cross-origin requests to the NooBaa S3
    endpoint. Chrome blocks these if the endpoint's certificate hasn't
    been trusted in this session. Navigating to the endpoint and bypassing
    the Chrome certificate interstitial establishes trust for the session.

    Args:
        endpoint (str): S3 endpoint hostname (e.g. "s3-openshift-storage.apps.example.com")

    """
    driver = SeleniumDriver()
    current_url = driver.current_url
    endpoint_url = (
        endpoint if endpoint.startswith("https://") else f"https://{endpoint}"
    )
    logger.info("Accepting certificate for S3 endpoint: %s", endpoint_url)
    driver.get(endpoint_url)
    try:
        body = driver.find_element(By.TAG_NAME, "body")
        body.send_keys("thisisunsafe")
    except WebDriverException as e:
        logger.warning(
            "Could not bypass certificate interstitial — endpoint may already be trusted: %s",
            e,
        )
    driver.get(current_url)
    logger.info("Returned to console after certificate acceptance")


def navigate_to_local_cluster(**kwargs):
    """
    Navigate to Local Cluster page, if not already there.

    On multicluster-hub (MCE/ACM) consoles the perspective switcher is a real
    dropdown, while on single-cluster consoles it is a static title. In both cases
    its title reflects the currently selected perspective, so the current
    perspective is read from that title to decide whether navigation is needed.
    This avoids probing for absent elements, which would otherwise emit failure
    screenshots and DOM dumps for the common "already local" case.

    :param kwargs: acm_page locators dict, timeout

    :raises TimeoutException: if the perspective switcher is not found
    """
    if "acm_page" in kwargs:
        acm_page_loc = kwargs["acm_page"]
    else:
        acm_page_loc = locators_for_current_ocp_version()["acm_page"]
    if "timeout" in kwargs:
        timeout = kwargs["timeout"]
    else:
        timeout = 30

    switcher = wait_for_element_to_be_visible(
        acm_page_loc["perspective-switcher-toggle"], timeout
    )
    current_perspective = switcher.text.strip()
    logger.info(f"Current perspective switcher title: '{current_perspective}'")

    if any(
        title in current_perspective
        for title in ("Core platform", "local-cluster", "Administrator")
    ):
        logger.info("Already on local cluster — skipping cluster navigation.")
        return

    logger.info(
        f"Perspective '{current_perspective}' is not the local cluster. "
        "Opening the perspective switcher to select the local cluster."
    )
    switcher.click()
    local_cluster_item = wait_for_element_to_be_visible(
        acm_page_loc["local-cluster_dropdown_item"], timeout
    )
    logger.info("Selecting the local cluster from the perspective switcher")
    local_cluster_item.click()


def navigate_to_all_clusters(**kwargs):
    """
    Navigate to All Clusters (Fleet management) page, if not already there.

    Mirrors navigate_to_local_cluster: the currently selected perspective is read
    from the perspective switcher title before deciding whether to switch, so no
    absent elements are searched (and no failure screenshots emitted) when the
    page is already on the all-clusters view.

    :param kwargs: acm_page locators dict, timeout

    :raises TimeoutException: if the perspective switcher is not found
    """
    if "acm_page" in kwargs:
        acm_page = kwargs["acm_page"]
    else:
        acm_page = locators_for_current_ocp_version()["acm_page"]
    if "timeout" in kwargs:
        timeout = kwargs["timeout"]
    else:
        timeout = 30

    switcher = wait_for_element_to_be_visible(
        acm_page["perspective-switcher-toggle"], timeout
    )
    current_perspective = switcher.text.strip()
    logger.info(f"Current perspective switcher title: '{current_perspective}'")

    if any(
        title in current_perspective for title in ("Fleet management", "All Clusters")
    ):
        logger.info("Already on all clusters — skipping cluster navigation.")
        return

    logger.info(
        f"Perspective '{current_perspective}' is not all clusters. "
        "Opening the perspective switcher to select all clusters."
    )
    switcher.click()
    all_clusters_item = wait_for_element_to_be_visible(
        acm_page["all-clusters_dropdown_item"], timeout
    )
    logger.info("Selecting all clusters from the perspective switcher")
    all_clusters_item.click()
