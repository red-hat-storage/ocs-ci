import logging
import re

import yaml

from ocs_ci.ocs.ui.base_ui import SeleniumDriver
from ocs_ci.ocs.ui.page_objects.data_foundation_tabs_common import CreateResourceForm

logger = logging.getLogger(__name__)

SET_EDITOR_TEXT_JS = "window.monaco.editor.getModels()[0].setValue(arguments[0]);"


class VolumeAttributesClassPage(CreateResourceForm):
    """
    Page object of the VolumeAttributesClasses page under the Storage menu of
    the OCP console.
    """

    def create_vac(self, manifest):
        """
        Create a VolumeAttributesClass through the console YAML editor.

        Args:
            manifest (dict): VolumeAttributesClass manifest to submit

        Returns:
            VolumeAttributesClassPage: The page object, to allow chaining
        """
        name = manifest["metadata"]["name"]
        logger.info(f"Create VolumeAttributesClass {name} via the console YAML editor")
        self.navigate_volumeattributesclasses_page()
        logger.info("Clicking 'Create' to open the VolumeAttributesClass YAML editor")
        self.proceed_resource_creation()
        self.wait_for_element_to_be_present(self.vac_loc["vac_yaml_editor"], timeout=60)
        logger.info("VolumeAttributesClass create page is loaded")
        logger.info(f"Setting the YAML editor content for VAC {name}")
        SeleniumDriver().execute_script(SET_EDITOR_TEXT_JS, yaml.safe_dump(manifest))
        logger.info(f"YAML editor content set for VAC {name}")
        self.take_screenshot("vac_yaml_filled")
        logger.info("Clicking 'Create' to submit the VolumeAttributesClass")
        self.do_click(self.vac_loc["vac_create_button"])
        # a successful create redirects to the details page of the new resource
        logger.info(f"Waiting for the details page of VAC {name}")
        self.wait_for_endswith_url(f".*{re.escape(name)}$")
        logger.info(f"VolumeAttributesClass {name} created, details page is shown")
        self.take_screenshot("vac_created")
        return self
