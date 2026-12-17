import logging

from selenium.common.exceptions import NoSuchElementException

from ocs_ci.ocs.ui.helpers_ui import format_locator
from ocs_ci.ocs.ui.page_objects.buckets_tab import BucketsTab

logger = logging.getLogger(__name__)


class ObjectLockTab(BucketsTab):
    """
    Page object for day-2 Object Lock actions in the ODF Console: enabling Object
    Lock and default retention on the bucket Properties tab, and setting per-object
    retention / legal hold from the object browser kebab modals.
    """

    def navigate_to_properties_tab(self, bucket_name):
        """
        Navigate into a bucket and open its Properties tab.

        Args:
            bucket_name (str): Name of the bucket to open.

        Returns:
            ObjectLockTab: self, to allow chaining.
        """
        self.navigate_to_bucket(bucket_name)
        logger.info(f"Opening Properties tab for bucket '{bucket_name}'")
        self.do_click(self.bucket_tab["properties_tab"], enable_screenshot=True)
        self.page_has_loaded()
        return self

    def enable_object_lock(self, bucket_name=None):
        """
        Enable Object Lock on a bucket from the Properties tab and confirm the dialog.

        Args:
            bucket_name (str, optional): If provided, navigate to the bucket's
                Properties tab first. If None, assumes the Properties tab is open.
        """
        if bucket_name:
            self.navigate_to_properties_tab(bucket_name)

        logger.info("Toggling the Object Lock switch")
        self.do_click(
            self.bucket_tab["object_lock_enable_toggle"], enable_screenshot=True
        )

        logger.info("Confirming Object Lock enablement in the dialog")
        self.wait_for_element_to_be_present(
            self.bucket_tab["object_lock_enable_confirm_button"], timeout=30
        )
        self.do_click(
            self.bucket_tab["object_lock_enable_confirm_button"], enable_screenshot=True
        )
        self.page_has_loaded()

    def get_object_lock_status(self):
        """
        Read the Object Lock status label from the Properties tab.

        Returns:
            str: The status text (e.g. "Enabled" / "Disabled").
        """
        status = self.get_element_text(self.bucket_tab["object_lock_status_label"])
        logger.info(f"Object Lock status label reads: '{status}'")
        return status

    def _fill_retention_dialog(self, mode, period, unit, submit=True):
        """
        Fill the retention dialog (mode tile + period + unit), optionally submitting.

        The default-retention modal ("Set default retention") and the per-object
        modal ("Set retention") are the same PatternFly form -- identical mode tiles,
        period input, unit select and Set button -- so both flows share the single
        ``default_retention_*`` locator set.

        Args:
            mode (str): UI-visible retention mode tile label.
            period (int): Retention period value.
            unit (str): UI-visible unit option label (e.g. "Days" / "Years").
            submit (bool): When True (default) click the dialog Set button. Set to
                False to fill the fields only -- used when the caller first wants to
                inspect whether the Set button is enabled (e.g. a COMPLIANCE shorten
                the UI is expected to block by disabling Set).
        """
        logger.info(f"Selecting retention mode tile '{mode}'")
        self.do_click(
            format_locator(self.bucket_tab["default_retention_mode_tile"], mode),
            enable_screenshot=True,
        )

        logger.info(f"Setting retention period to {period}")
        self.do_clear(self.bucket_tab["default_retention_period_input"])
        self.do_send_keys(
            self.bucket_tab["default_retention_period_input"], str(period)
        )

        logger.info(f"Selecting retention unit '{unit}'")
        self.do_click(self.bucket_tab["default_retention_unit_dropdown"])
        self.do_click(
            format_locator(self.bucket_tab["default_retention_unit_option"], unit),
            enable_screenshot=True,
        )

        if submit:
            logger.info("Submitting the retention dialog")
            self.do_click(
                self.bucket_tab["default_retention_save_button"], enable_screenshot=True
            )
            self.page_has_loaded()

    def is_object_retention_save_enabled(self):
        """
        Report whether the per-object Set retention modal's "Set" button is enabled.

        The console blocks an invalid change (e.g. shortening a COMPLIANCE retention)
        by disabling "Set" rather than rejecting on submit, so checking this is both
        the correct signal and avoids a ~30s clickable-timeout + AI-fallback when the
        button never enables. PatternFly may render the block either as the native
        ``disabled`` attribute or as ``aria-disabled="true"`` on an otherwise focusable
        button (kept focusable for its tooltip), so both are checked.

        Returns:
            bool: True if the "Set" button is present and enabled; False if it is
            present but disabled.

        Raises:
            NoSuchElementException: if the "Set" button is not present -- that means the
                Set retention modal is not open, which is a test failure rather than a
                "disabled" result. Callers must open the modal first and should assert
                :meth:`is_set_retention_modal_open` before relying on this.
        """
        if not self.check_element_presence(
            self.bucket_tab["default_retention_save_button"][::-1],
            timeout=15,
            use_fallback=False,
        ):
            raise NoSuchElementException(
                "Set retention button not present; the Set retention modal is not open"
            )
        disabled = self.get_element_attribute(
            self.bucket_tab["default_retention_save_button"], "disabled", safe=True
        )
        aria_disabled = self.get_element_attribute(
            self.bucket_tab["default_retention_save_button"], "aria-disabled", safe=True
        )
        logger.info(
            f"Set retention button disabled={disabled!r} "
            f"aria-disabled={aria_disabled!r}"
        )
        return not disabled and aria_disabled != "true"

    def set_default_retention(self, mode, period, unit="Days"):
        """
        Enable default retention on the Properties tab and set its mode/period/unit.

        Assumes Object Lock is already enabled and the Properties tab is open.

        Args:
            mode (str): UI-visible retention mode tile label.
            period (int): Retention period value.
            unit (str): UI-visible unit option label (default "Days").
        """
        logger.info("Toggling the Default Retention switch")
        self.do_click(
            self.bucket_tab["default_retention_toggle"], enable_screenshot=True
        )
        self._fill_retention_dialog(mode, period, unit)

    def update_default_retention(self, mode, period, unit="Days"):
        """
        Edit the existing default retention on the Properties tab.

        Assumes default retention was already set and the Properties tab is open.

        Args:
            mode (str): UI-visible retention mode tile label.
            period (int): Retention period value.
            unit (str): UI-visible unit option label (default "Days").
        """
        logger.info("Clicking Edit on the existing default retention")
        self.do_click(
            self.bucket_tab["default_retention_edit_button"], enable_screenshot=True
        )
        self._fill_retention_dialog(mode, period, unit)

    def _open_object_action_modal(self, object_key, kebab_option_key):
        """
        Open an object's row kebab and click an action that opens a modal.

        The console has NO per-object retention/legal-hold drawer: the row kebab's
        "Set Retention" / "Legal hold" items open their modal directly, with no
        intermediate drawer or Edit step.

        Args:
            object_key (str): The object key visible in the object browser.
            kebab_option_key (str): bucket_tab locator key of the kebab menu item.
        """
        logger.info(f"Opening row kebab for object '{object_key}'")
        self.do_click(
            format_locator(self.bucket_tab["object_row_kebab"], object_key),
            enable_screenshot=True,
        )
        self.do_click(self.bucket_tab[kebab_option_key], enable_screenshot=True)
        self.page_has_loaded()

    def open_object_retention(self, object_key, bucket_name=None):
        """
        Open the per-object Set Retention modal from the object-row kebab.

        Args:
            object_key (str): The object key visible in the object browser.
            bucket_name (str, optional): If provided, navigate to the bucket first.

        Returns:
            ObjectLockTab: self, to allow chaining.
        """
        if bucket_name:
            self.navigate_to_bucket(bucket_name)
        self._open_object_action_modal(object_key, "object_kebab_set_retention_option")
        return self

    def edit_object_retention(self, mode, period, unit="Days", submit=True):
        """
        Fill (and by default submit) the per-object Set Retention modal (opened via
        :meth:`open_object_retention`).

        The console surfaces no per-object retention status, so the caller verifies
        the outcome (e.g. whether a shorten / downgrade was blocked) via the S3 API.

        Args:
            mode (str): UI-visible retention mode tile label.
            period (int): Retention period value.
            unit (str): UI-visible unit option label (default "Days").
            submit (bool): When False, fill the fields without clicking "Set" -- use
                with :meth:`is_object_retention_save_enabled` to check whether the UI
                blocked the change by disabling "Set".
        """
        self._fill_retention_dialog(mode, period, unit, submit=submit)

    def is_set_retention_modal_open(self):
        """
        Check whether the per-object Set Retention modal is currently displayed.

        Returns:
            bool: True if the "Set retention" modal is present.
        """
        # check_element_presence expects (By, value); bucket_tab stores (value, By).
        return self.check_element_presence(
            self.bucket_tab["set_retention_modal_title"][::-1],
            timeout=15,
            use_fallback=False,
        )

    def close_modal(self):
        """
        Close the currently open modal via its header close (X) button, if one is
        open. Safe to call when no modal is present (e.g. after a submit that already
        dismissed it, or a blocked action that left it open) -- it is a no-op then.

        A lingering modal backdrop intercepts clicks on the rest of the page (e.g. the
        left-nav), so callers should dismiss modals before navigating away.
        """
        if self.check_element_presence(
            self.bucket_tab["modal_close_button"][::-1], timeout=5, use_fallback=False
        ):
            logger.info("Closing the open modal")
            self.do_click(self.bucket_tab["modal_close_button"], enable_screenshot=True)
            self.page_has_loaded()
        else:
            logger.info("No open modal to close")

    def open_object_legal_hold(self, object_key, bucket_name=None):
        """
        Open the per-object Legal hold modal from the object-row kebab.

        Args:
            object_key (str): The object key visible in the object browser.
            bucket_name (str, optional): If provided, navigate to the bucket first.

        Returns:
            ObjectLockTab: self, to allow chaining.
        """
        if bucket_name:
            self.navigate_to_bucket(bucket_name)
        self._open_object_action_modal(object_key, "object_kebab_legal_hold_option")
        return self

    def apply_object_legal_hold(self):
        """
        Confirm applying legal hold from the open "Apply legal hold" confirmation.
        """
        logger.info("Clicking Apply on the legal hold confirmation")
        self.do_click(
            self.bucket_tab["legal_hold_apply_button"], enable_screenshot=True
        )
        self.page_has_loaded()

    def remove_object_legal_hold(self):
        """
        Confirm removing legal hold from the open "Remove legal hold" confirmation.
        """
        logger.info("Clicking Remove on the legal hold confirmation")
        self.do_click(
            self.bucket_tab["legal_hold_remove_button"], enable_screenshot=True
        )
        self.page_has_loaded()
