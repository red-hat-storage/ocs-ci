import logging
from selenium.webdriver.common.by import By
from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.utility.utils import get_ocp_version

logger = logging.getLogger(__name__)

osd_sizes = ("512", "2048", "4096", "0.5 TiB", "1 TiB", "2 TiB", "4 TiB", "8 TiB")

OCS_OPERATOR = "OpenShift Container Storage"
ODF_OPERATOR = "OpenShift Data Foundation"
LOCAL_STORAGE = "Local Storage"

login = {
    "pre_login_page_title": "Log In",
    "login_page_title": "Log in · Red Hat OpenShift Container Platform",
    "ocp_page": "Overview · Red Hat OpenShift Container Platform",
    "username": ("inputUsername", By.ID),
    "password": ("inputPassword", By.ID),
    "click_login": ("//button[text()='Log in']", By.XPATH),
    "kubeadmin_login_approval": ('a[title="Log in with kube:admin"]', By.CSS_SELECTOR),
    "proceed_to_login_btn": ("button[type='submit']", By.CSS_SELECTOR),
    # username_my_htpasswd matches for any IDP that has "my_htpasswd" in the name
    "username_my_htpasswd": (
        'a[title^="Log in with my_htpasswd"]',
        By.CSS_SELECTOR,
    ),
    "skip_tour": ('button[data-test="tour-step-footer-secondary"]', By.CSS_SELECTOR),
    # Console logout locators
    "user_dropdown": ("//button[contains(@class, 'co-user-menu')]", By.XPATH),
    "logout_button": ("//span[text()='Log out']/ancestor::button", By.XPATH),
}

ibm_cloud_managed = (
    config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
    and config.ENV_DATA["deployment_type"] == "managed"
)
login_ibm_cloud = {
    "continue_button": ("continue-button", By.ID),
    "login_page_title": "IBMid - Sign in or create an IBMid",
    "w3id_page_title": "w3id",
    "w3id_credentials_signin": ("credentialSignin", By.ID),
    "w3id_username": ("user-name-input", By.ID),
    "w3id_password": ("password-input", By.ID),
    "w3id_singin": ("login-button", By.ID),
    "w3id_2fa": ("totp_0_label", By.ID),
    "w3id_2fa_otp_input": ("otp-input", By.ID),
    "w3id_2fa_otp_sumbit_btn": ("submit_btn", By.ID),
    "_input2fa_input": ("mfa-authenticate-totp-input-verification-code", By.ID),
    "login_2fa_verify": ("mfa-authenticate-totp-button-verify", By.ID),
    "ocp_page": "Overview · Red Hat OpenShift Container Platform",
    "username": ("username", By.ID),
    "password": ("password", By.ID),
    "click_login": ("signinbutton", By.ID),
}
if ibm_cloud_managed:
    login.update(login_ibm_cloud)

azure_managed = ""
if (
    config.ENV_DATA["platform"] == constants.AZURE_PLATFORM
    and config.ENV_DATA["deployment_type"] == "managed"
):
    azure_managed = "Azure "
login_4_11 = {
    "ocp_page": f"Overview · {azure_managed}Red Hat OpenShift",
    "login_page_title": "Log in · Red Hat OpenShift",
}
# Bug opened in Jira https://issues.redhat.com/browse/OCPBUGS-15419. Tmp solution to check locators
login_4_14 = {
    "ocp_page": "Cluster · Red Hat OpenShift",
}
login_4_19 = {
    "click_login": ("co-login-button", By.ID),
}

# Client cluster OAuth login locators (HCI client clusters only)
login_client_oauth = {
    "click_login": ("//button[@type='submit']", By.XPATH),
}

deployment = {
    "click_install_ocs": (
        'a[data-test-id="operator-install-btn"], a[data-test="catalog-details-modal-cta"]',
        By.CSS_SELECTOR,
    ),
    "choose_ocs_version": (
        'a[data-test="ocs-operator-redhat-operators-openshift-marketplace"]',
        By.CSS_SELECTOR,
    ),
    "filter_operator_namespace": (
        'input[data-test="name-filter-input"]',
        By.CSS_SELECTOR,
    ),
    "openshift_operators_namespace": ("openshift-operators", By.LINK_TEXT),
    "search_operators": ('input[placeholder="Filter by keyword..."]', By.CSS_SELECTOR),
    "operators_tab": ("//button[text()='Operators']", By.XPATH),
    "operatorhub_tab": ("OperatorHub", By.LINK_TEXT),
    "installed_operators_tab": ("Installed Operators", By.LINK_TEXT),
    "storage_cluster_tab": (
        'a[data-test-id="horizontal-link-Storage Cluster"]',
        By.CSS_SELECTOR,
    ),
    "ocs_operator_installed": (
        'a[data-test-operator-row="OpenShift Container Storage"]',
        By.CSS_SELECTOR,
    ),
    "search_operator_installed": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
    "thin_sc": ('a[id="thin-link"]', By.CSS_SELECTOR),
    "thin-csi_sc": ("//span[text()='(default) | csi.vsphere.vmware.com']", By.XPATH),
    "gp2_sc": ('a[id="gp2-link"]', By.CSS_SELECTOR),
    "standard_sc": ('a[id="standard-link"]', By.CSS_SELECTOR),
    "standard_csi_sc": ('a[id="standard-csi-link"]', By.CSS_SELECTOR),
    "managed-premium_sc": ('a[id="managed-premium-link"]', By.CSS_SELECTOR),
    "osd_size_dropdown": ('button[data-test-id="dropdown-button"]', By.CSS_SELECTOR),
    "512": ('button[data-test-dropdown-menu="512Gi"]', By.CSS_SELECTOR),
    "2048": ('button[data-test-dropdown-menu="2Ti"]', By.CSS_SELECTOR),
    "4096": ('button[data-test-dropdown-menu="4Ti"]', By.CSS_SELECTOR),
    "all_nodes": ('input[aria-label="Select all rows"]', By.CSS_SELECTOR),
    "wide_encryption": ('//*[@id="cluster-wide-encryption"]', By.XPATH),
    "class_encryption": ('//*[@id="storage-class-encryption"]', By.XPATH),
    "advanced_encryption": ('//*[@id="advanced-encryption"]', By.XPATH),
    "kms_service_name": ('//*[@id="kms-service-name"]', By.XPATH),
    "kms_address": ('//*[@id="kms-address"]', By.XPATH),
    "kms_address_port": ('//*[@id="kms-address-port"]', By.XPATH),
    "kms_token": ('//*[@id="kms-token"]', By.XPATH),
    "create_on_review": ("//button[text()='Create']", By.XPATH),
    "search_ocs_installed": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
    "all_nodes_lso": (
        'input[id="auto-detect-volume-radio-all-nodes"]',
        By.CSS_SELECTOR,
    ),
    "lv_name": ('input[id="create-lvs-volume-set-name"]', By.CSS_SELECTOR),
    "sc_name": ('input[id="create-lvs-storage-class-name"]', By.CSS_SELECTOR),
    "all_nodes_create_sc": ('input[id="create-lvs-radio-all-nodes"]', By.CSS_SELECTOR),
    "storage_class_dropdown_lso": (
        'button[id="storage-class-dropdown"]',
        By.CSS_SELECTOR,
    ),
    "localblock_sc": ('a[id="localblock-link"]', By.CSS_SELECTOR),
    "choose_local_storage_version": (
        "//button[@aria-labelledby='local-storage-operator-{}-openshift-marketplace']",
        By.XPATH,
    ),
    "click_install_lso": (
        'a[data-test-id="operator-install-btn"], a[data-test="catalog-details-modal-cta"]',
        By.CSS_SELECTOR,
    ),
    "yes": ("//*[contains(text(), 'Yes')]", By.XPATH),
    "next": ("//*[contains(text(), 'Next')]", By.XPATH),
    "enable_in_transit_encryption": (
        'input[data-test="in-transit-encryption-checkbox"]',
        By.CSS_SELECTOR,
    ),
    "enable_nfs": ('input[id="enable-nfs"]', By.CSS_SELECTOR),
    "configure_odf": ('button[data-test="configure-data-foundation"]', By.CSS_SELECTOR),
    "setup_storage_cluster": ("#setup-storage-cluster", By.CSS_SELECTOR),
}

deployment_4_6 = {
    "click_install_ocs_page": ("//button[text()='Install']", By.XPATH),
    "create_storage_cluster": ("//button[text()='Create Storage Cluster']", By.XPATH),
    "internal_mode": ('input[value="Internal"]', By.CSS_SELECTOR),
    "internal-attached_devices": (
        'input[value="Internal - Attached Devices"]',
        By.CSS_SELECTOR,
    ),
    "storage_class_dropdown": (
        'button[id="ceph-sc-dropdown"]',
        By.CSS_SELECTOR,
    ),
    "enable_encryption": (
        '//span[contains(@class, "c-switch__toggle")]',
        By.XPATH,
    ),
    "click_install_lso_page": ("//button[text()='Install']", By.XPATH),
    "project_dropdown": (
        'button[class*="c-dropdown__toggle"][class*="m-plain"]',
        By.CSS_SELECTOR,
    ),
    "OpenShift Container Storage": ('a[id="openshift-storage-link"]', By.CSS_SELECTOR),
    "Local Storage": ('a[id="openshift-local-storage-link"]', By.CSS_SELECTOR),
}

deployment_4_7 = {
    "click_install_ocs_page": ('button[data-test="install-operator"]', By.CSS_SELECTOR),
    "create_storage_cluster": ('button[data-test="item-create"]', By.CSS_SELECTOR),
    "internal_mode": ('input[data-test="Internal-radio-input"]', By.CSS_SELECTOR),
    "internal-attached_devices": (
        'input[data-test="Internal - Attached Devices-radio-input"]',
        By.CSS_SELECTOR,
    ),
    "storage_class_dropdown": (
        'button[data-test="storage-class-dropdown"]',
        By.CSS_SELECTOR,
    ),
    "enable_encryption": ('input[data-test="encryption-checkbox"]', By.CSS_SELECTOR),
    "click_install_lso_page": ('button[data-test="install-operator"]', By.CSS_SELECTOR),
}

deployment_4_9 = {
    "drop_down_projects": (
        'button[class*="c-menu-toggle"].co-namespace-dropdown__menu-toggle',
        By.CSS_SELECTOR,
    ),
    "enable_default_porjects": (
        '[class*="c-switch__toggle"]',
        By.CSS_SELECTOR,
    ),
    "choose_openshift-storage_project": (
        "//button[@role='menuitem'][normalize-space()='"
        + config.ENV_DATA["cluster_namespace"]
        + "']",
        By.XPATH,
    ),
    "choose_all_projects": ("//span[text()='All Projects']", By.XPATH),
    "click_odf_operator": (
        'a[data-test="odf-operator-redhat-operators-openshift-marketplace"]',
        By.CSS_SELECTOR,
    ),
    "enable_console_plugin": ('input[data-test="Enable-radio-input"]', By.CSS_SELECTOR),
    "odf_operator_installed": (
        'a[data-test-operator-row="OpenShift Data Foundation"]',
        By.CSS_SELECTOR,
    ),
    "storage_system_tab": (
        'a[data-test-id="horizontal-link-Storage System"]',
        By.CSS_SELECTOR,
    ),
    "internal_mode_odf": ('input[id="bs-existing"]', By.CSS_SELECTOR),
    "create_storage_system": (
        "//button[.//span[text()='Create storage system']]",
        By.XPATH,
    ),
    "choose_lso_deployment": ('input[id="bs-local-devices"]', By.CSS_SELECTOR),
    "refresh_popup": (
        "//button[normalize-space()='Refresh web console']",
        By.XPATH,
    ),
    "view_installed_operators_btn": (
        "a[data-test='view-installed-operators-btn']",
        By.CSS_SELECTOR,
    ),
    "dismiss_welcome_modal": (
        "button[aria-label='Close'], "
        "[class*='c-modal-box'] button[class*='m-plain'], "
        "[class*='l-bullseye'] button[class*='m-plain']",
        By.CSS_SELECTOR,
    ),
    "odf_operator_row_succeeded": (
        "//tr[.//a[contains(@data-test-operator-row,'{}')]]"
        "//span[@data-test='status-text' and contains(text(),'Succeeded')]",
        By.XPATH,
    ),
    "advanced_deployment": ("//span[text()='Advanced']", By.XPATH),
    "expand_advanced_mode": (
        'button[class*="c-select__toggle"]',
        By.CSS_SELECTOR,
    ),
    "mcg_only_option": ("//button[text()='MultiCloud Object Gateway']", By.XPATH),
    "plugin-available": ("//*[text()='Plugin available']", By.XPATH),
}

deployment_4_10 = {
    "mcg_only_option_4_10": ("//span[text()='MultiCloud Object Gateway']", By.XPATH),
    "enable_taint_node": ('input[id="taint-nodes"]', By.CSS_SELECTOR),
    "gp2-csi_sc": ('a[id="gp2-csi-link"]', By.CSS_SELECTOR),
    "gp3-csi_sc": ('a[id="gp3-csi-link"]', By.CSS_SELECTOR),
}

deployment_4_11 = {
    "osd_size_dropdown": ("//div[@data-test-id='dropdown-button']", By.XPATH),
    "thin_sc": ("thin-link", By.ID),
    "gp2_sc": ("gp2-link", By.ID),
    "gp2-csi_sc": ("gp2-csi-link", By.ID),
    "gp3-csi_sc": ("gp3-csi-link", By.ID),
    "managed-csi_sc": ("managed-csi-link", By.ID),
    "standard_sc": ("standard-link", By.ID),
    "512": ('//li[@data-test-dropdown-menu="0.5 TiB"]/button', By.XPATH),
    "2048": ('//li[@data-test-dropdown-menu="2 TiB"]/button', By.XPATH),
    "4096": ('//li[@data-test-dropdown-menu="4 TiB"]/button', By.XPATH),
}

deployment_4_12 = {
    "standard_csi_sc": ("standard-csi-link", By.ID),
}

deployment_4_15 = {
    "drop_down_projects": (
        'button[class*="c-menu-toggle"].co-namespace-dropdown__menu-toggle',
        By.CSS_SELECTOR,
    ),
    "drop_down_performance": (
        "//*[contains(@class, 'c-select') and contains(@class, 'odf-configure-performance__selector')]",
        By.XPATH,
    ),
    "lean_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Lean mode')]",
        By.XPATH,
    ),
    "balanced_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Balanced mode')]",
        By.XPATH,
    ),
    "performance_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Performance mode')]",
        By.XPATH,
    ),
}

deployment_4_16 = {
    "osd_size_dropdown": (
        "//*[@class='c-select dropdown--full-width'] | "
        "//*[@class='c-select dropdown--full-width']",
        By.XPATH,
    ),
    "drop_down_performance": (
        "//*[contains(@class,'c-select') and contains(@class,'odf-configure-performance__selector') "
        "and contains(@class,'u-mb-md')]",
        By.XPATH,
    ),
    "lean_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Lean mode')]",
        By.XPATH,
    ),
    "balanced_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Balanced mode')]",
        By.XPATH,
    ),
    "performance_mode": (
        "//span[contains(@class, 'c-select__menu-item-main') and contains(text(), 'Performance mode')]",
        By.XPATH,
    ),
}

deployment_4_17 = {
    "osd_size_dropdown": (
        "//div[contains(@class, 'select') and contains(@class, 'dropdown--full-width')]",
        By.XPATH,
    ),
}

deployment_4_19 = {
    "create_storage_cluster": (
        "(//a[@data-test-id='horizontal-link-Storage Systems'])",
        By.XPATH,
    ),
    "storage_system_btn": ("yaml-create", By.ID),
    "click_odf_operator": (
        '//button[@id="odf-operator-redhat-operators-openshift-marketplace-input"] | '
        '//div[@data-test="odf-operator-redhat-operators-openshift-marketplace"] | '
        '//a[@data-test="odf-operator-redhat-operators-openshift-marketplace"]',
        By.XPATH,
    ),
    "0.5 TiB": ('button[data-test-dropdown-menu="0.5 TiB"]', By.CSS_SELECTOR),
}
deployment_4_21 = {
    "osd_size_dropdown": (
        "//button[contains(@aria-label, 'select') and contains(@class, 'dropdown--full-width')]",
        By.XPATH,
    ),
    "0.5 TiB": ('//li[@data-test-dropdown-menu="0.5 TiB"]/button', By.XPATH),
    "1 TiB": ('//li[@data-test-dropdown-menu="1 TiB"]/button', By.XPATH),
    "2 TiB": ('//li[@data-test-dropdown-menu="2 TiB"]/button', By.XPATH),
    "4 TiB": ('//li[@data-test-dropdown-menu="4 TiB"]/button', By.XPATH),
    "8 TiB": ('//li[@data-test-dropdown-menu="8 TiB"]/button', By.XPATH),
    "drop_down_performance": (
        "//button[contains(@class,'odf-configure-performance__selector')]",
        By.XPATH,
    ),
    "lean_mode": (
        "//span[contains(@class, 'menu') and contains(text(), 'Lean mode')]",
        By.XPATH,
    ),
    "balanced_mode": (
        "//span[contains(@class, 'menu') and contains(text(), 'Balanced mode')]",
        By.XPATH,
    ),
    "performance_mode": (
        "//span[contains(@class, 'menu') and contains(text(), 'Performance mode')]",
        By.XPATH,
    ),
}

deployment_4_22 = {
    "advanced_settings_step": (
        "//*[contains(text(), 'Advanced settings')]",
        By.XPATH,
    ),
    "enable_forceful_deployment": (
        "input#enable-forceful-deployment",
        By.CSS_SELECTOR,
    ),
    "forceful_deployment_confirmation": (
        "input#forceful-deployment-confirmation",
        By.CSS_SELECTOR,
    ),
    "next_button_element": (
        "//button[normalize-space(.)='Next']",
        By.XPATH,
    ),
    "use_erasure_coding": ("input#use-erasure-coding", By.CSS_SELECTOR),
    # Perspective switcher for ACM hub cluster (PF v6)
    "perspective_switcher_toggle": (
        'button[data-test-id="perspective-switcher-toggle"]',
        By.CSS_SELECTOR,
    ),
    "select_core_platform": (
        "//h2[normalize-space()='Core platform']"
        "/ancestor::button[contains(@class, 'c-menu__item')]",
        By.XPATH,
    ),
    # PF v6 sidebar navigation locators
    "operators_tab": (
        "//*[contains(@class, 'nav__link') and " "normalize-space()='Operators']",
        By.XPATH,
    ),
    "installed_operators_tab": (
        "//*[contains(@class, 'nav__link') and "
        "normalize-space()='Installed Operators']",
        By.XPATH,
    ),
    # MCO operator locators for rebranding validation
    "mco_search_operators": (
        "//input[@data-test='name-filter-input']",
        By.XPATH,
    ),
    "mco_operator_row": (
        "//a[@data-test-operator-row='DF Multicluster Orchestrator']",
        By.XPATH,
    ),
    "mco_operator_row_old_name": (
        "//a[@data-test-operator-row='ODF Multicluster Orchestrator']",
        By.XPATH,
    ),
    "operator_display_name": (
        "//div[contains(@class,'co-clusterserviceversion-logo')]//h1",
        By.XPATH,
    ),
    "operator_provider": (
        "//dt[normalize-space(.)='Provider']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "operator_description": (
        "//h5[normalize-space()='Description']/following-sibling::p[1]",
        By.XPATH,
    ),
    "operator_installed_status": (
        "//dt[normalize-space(.)='Status']/following-sibling::dd[1]//span[@data-test='status-text']",
        By.XPATH,
    ),
    "ec_scheme_table_rows": (
        "//table[@aria-label='Erasure coding scheme selection']//tbody/tr",
        By.XPATH,
    ),
    "ec_scheme_radio": (
        "//tr[.//td[@data-label='Scheme (k+m)' and "
        "starts-with(normalize-space(.), '{}')]]"
        "//input[@name='radioGroup']",
        By.XPATH,
    ),
    "_ec_row_scheme_cell": (
        ".//td[@data-label='Scheme (k+m)']",
        By.XPATH,
    ),
    "_ec_row_effective_capacity_cell": (
        ".//td[@data-label='Effective capacity']",
        By.XPATH,
    ),
}

generic_locators = {
    "project_selector": (
        "//span[contains(@class, 'c-menu-toggle__text') and contains(text(), 'Project:')]",
        By.XPATH,
    ),
    "select_openshift-storage_project": (
        'a[id="openshift-storage-link"]',
        By.CSS_SELECTOR,
    ),
    "create_resource_button": ("yaml-create", By.ID),
    "search_resource_field": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
    "first_dropdown_option": (
        'a[data-test="dropdown-menu-item-link"], '
        'li[data-test="dropdown-menu-item-link"] button',
        By.CSS_SELECTOR,
    ),
    "storage_class": (
        "//span[@class='odf-resource-item' and contains(text(), '{}')] ",
        By.XPATH,
    ),
    "second_dropdown_option": (
        '//a[@data-test="dropdown-menu-item-link"]/../../li[2] | '
        '//li[@data-test="dropdown-menu-item-link"][2]//button',
        By.XPATH,
    ),
    "actions": (
        '//button[@aria-label="Actions"]| //div[@data-test-id="details-actions"]//button[normalize-space()="Actions"]| '
        '//span[contains(@class,"c-dropdown__toggle-text") and text()="Actions"]/..',
        By.XPATH,
    ),
    "three_dots": ('//button[@aria-label="Actions"]', By.XPATH),
    "three_dots_specific_resource": (
        "//td[@id='name']//a[contains(text(), '{}')]/../../..//button[@aria-label='Actions'] | "
        "//tr[contains(., '{}')]//button[contains(@data-test, 'kebab-button')]",
        By.XPATH,
    ),
    "resource_link": (
        "//a[@data-test='resource-link-{}'] | "
        "//td[@id='name']//a[contains(text(),'{}')] | "
        "//td[@data-label='Name']//a[contains(text(),'{}')] | "
        "//td[@data-label='name']//a[contains(text(),'{}')]",
        By.XPATH,
    ),
    "confirm_action": (
        'button[id="confirm-action"],button[data-test="delete-action"]',
        By.CSS_SELECTOR,
    ),
    "confirm_dilog_input": ("//*[@role='dialog']//input", By.XPATH),
    "confirm_delete_resource": (
        "//*[@role='dialog']//button[normalize-space(.)='Delete']",
        By.XPATH,
    ),
    "cancel_delete_resource": (
        'button[data-test="cancel-action"]',
        By.CSS_SELECTOR,
    ),
    "close_dialog": ("button[aria-label='Close']", By.XPATH),
    "submit_form": ('button[type="submit"]', By.CSS_SELECTOR),
    "ocs_operator": ('//h1[text()="OpenShift Container Storage"]', By.XPATH),
    "kebab_button": ('button[data-test-id="kebab-button"', By.CSS_SELECTOR),
    "resource_status": ('span[data-test="status-text"]', By.CSS_SELECTOR),
    "check_first_row_checkbox": ('input[name="checkrow0"]', By.CSS_SELECTOR),
    "remove_search_filter": ('button[aria-label="close"]', By.CSS_SELECTOR),
    "delete_resource_kebab_button": ('//*[contains(text(), "Delete")]', By.XPATH),
    "text_input_popup_rules": (
        "//div[contains(@class, 'helper-text__item-text')] | "
        "//div[@data-test='field-requirements-popover']//div[contains(@class, 'helper-text__item-text')] | "
        "//ul//span[contains(@class, 'helper-text__item-text')]",
        By.XPATH,
    ),
    "ocp-overview-status-storage-popup-btn": (
        "//button[@type='button'][normalize-space()='Storage']",
        By.XPATH,
    ),
    "ocp-overview-status-storage-popup-content": (
        "//div[contains(@class, 'popover__content')]//div[contains(.,'Storage')]",
        By.XPATH,
    ),
    "searchbar-dropdown": (
        "//div[contains(@class, 'toolbar__item')]//span[contains(@class, 'dropdown__toggle-text')] | "
        "//div[contains(@class, 'input-group')]//button/span",
        By.XPATH,
    ),
    "searchbar_drop_down": ("//button[@data-test-id='dropdown-button']", By.XPATH),
    "searchbar-select-name": ("//button[@id='NAME-link']", By.XPATH),
    "searchbar-select-label": ("//button[@id='LABEL-link']", By.XPATH),
    "searchbar_input": (
        "//input[@data-test-id='item-filter'] | "
        "//input[@placeholder='Search by name...'] | "
        "//input[@placeholder='Filter by Name']",
        By.XPATH,
    ),
    "resource_from_list_by_name": (
        "//td[@id='name']//a[contains(text(), '{}')]",
        By.XPATH,
    ),
    "resource_list_breadcrumbs": ("//*[@data-test-id='breadcrumb-link-1']", By.XPATH),
    "actions_of_resource_from_list": (
        "//tr[contains(., '{}')]//button[@aria-label='Kebab toggle'] | "
        "//tr[contains(., '{}')]//button[contains(@data-test,'kebab-button')]",
        By.XPATH,
    ),
    "delete_resource": (
        'li[id="Delete"] a[role="menuitem"], button[id="Delete"]',
        By.CSS_SELECTOR,
    ),
    "close_modal_btn": ("//button[@id='modal-close-action']", By.XPATH),
    # project name in the dropdown header
    "project_selected": (
        "//span[contains(@class,'menu-toggle__text') and contains(text(), 'Project: {}')]",
        By.XPATH,
    ),
    # project name in the dropdown list, tested on OCP 4.14 and OCP 4.15
    "test-project-link": (
        "//li[contains(@class, 'c-menu__list-item')]/descendant::*//*[text()='{}']",
        By.XPATH,
    ),
    "show_default_projects_toggle": (
        "input[class*='c-switch__input']",
        By.CSS_SELECTOR,
    ),
    "developer_selected": ("//h2[.='Developer']", By.XPATH),
    "administrator_selected": ("//h2[.='Administrator']", By.XPATH),
    "blockpool_name": ("//a[text()='{}']", By.XPATH),
    "openshift-operators": (
        "//a[@data-test-operator-row='ODF Multicluster Orchestrator']"
    ),
    "error_boundary_test": ("[data-test='error-boundary']", By.CSS_SELECTOR),
    "error_boundary_test_id": ("[data-test-id='error-boundary']", By.CSS_SELECTOR),
    "co_error_boundary": (".co-error-boundary", By.CSS_SELECTOR),
    "error_boundary_test_contains": (
        "[data-test*='error-boundary']",
        By.CSS_SELECTOR,
    ),
    "empty_state_danger": (
        "[class*='empty-state--danger'], [class*='empty-state'][class*='danger']",
        By.CSS_SELECTOR,
    ),
    "toast_alert_group": (
        "[data-test='toast-notifications'], [class*='c-alert-group'][class*='m-toast']",
        By.CSS_SELECTOR,
    ),
    "toast_alert": (
        "[class*='c-alert']:not([class*='c-alert__'])",
        By.CSS_SELECTOR,
    ),
    "toast_alert_title": (
        "[class*='c-alert__title']",
        By.CSS_SELECTOR,
    ),
    "toast_alert_description": (
        "[class*='c-alert__description']",
        By.CSS_SELECTOR,
    ),
}

generic_locators_4_19 = {
    "resource_from_list_by_name": (
        "//td[@data-label='name']//a[contains(text(), '{}')]",
        By.XPATH,
    ),
}

ocs_operator_locators = {
    "backingstore_page": (
        'a[data-test-id="horizontal-link-Backing Store"], button[data-test="horizontal-link-Backing Store"]',
        By.CSS_SELECTOR,
    ),
    "namespacestore_page": (
        'a[data-test-id="horizontal-link-Namespace Store"], button[data-test="horizontal-link-Namespace Store"]',
        By.CSS_SELECTOR,
    ),
    "bucketclass_page": (
        'a[data-test-id="horizontal-link-Bucket Class"], button[data-test="horizontal-link-Bucket Class"]',
        By.CSS_SELECTOR,
    ),
}

mcg_stores = {
    "aws_secret_search_field": (
        'input[data-test-id="dropdown-text-filter"]',
        By.CSS_SELECTOR,
    ),
    "target_bucket": ("target-bucket", By.ID),
    "store_provider_dropdown": (
        "//label[@for='provider-name']/../following-sibling::*",
        By.XPATH,
    ),
    "store_dropdown_option": (
        "//ul[contains(@class, 'c-dropdown__menu')]//a[normalize-space()='{value}'] | "
        "//ul[contains(@class, 'c-menu__list')]//button[@id='{value}']",
        By.XPATH,
    ),
    "store_secret_option": ("//*[contains(text(), '{}')]", By.XPATH),
    "store_region_dropdown": (
        "//label[@for='region']/../following-sibling::*",
        By.XPATH,
    ),
    "store_switch_to_secret": (
        "//*[normalize-space()='Switch to Secret']",
        By.XPATH,
    ),
    "store_secret_dropdown": (
        "//label[normalize-space()='Secret Key']/../following-sibling::*//button[contains(@class, 'c-menu-toggle')] | "
        "//span[normalize-space()='Select Secret']/ancestor::button[contains(@class, 'c-menu-toggle')]",
        By.XPATH,
    ),
    "store_target_bucket_input": ("//input[@aria-label='Target Bucket']", By.XPATH),
    "create_store_btn": (
        "//button[@type='submit']",
        By.XPATH,
    ),
}

bucketclass = {
    "standard_type": ("Standard", By.ID),
    "namespace_type": ("Namespace", By.ID),
    "bucketclass_name": ("bucketclassname-input", By.ID),
    "spread_policy": ('input[data-test="placement-policy-spread1"]', By.CSS_SELECTOR),
    "mirror_policy": ('input[data-test="placement-policy-mirror1"]', By.CSS_SELECTOR),
    "single_policy": ("Single", By.ID),
    "multi_policy": ("Multi", By.ID),
    "cache_policy": ("Cache", By.ID),
    "nss_dropdown": ('button[data-test="nns-dropdown-toggle"]', By.CSS_SELECTOR),
    "nss_option_template": ('button[data-test="{}"]', By.CSS_SELECTOR),
    "bs_dropdown": ('button[data-test="nbs-dropdown-toggle"]', By.CSS_SELECTOR),
    "first_bs_dropdown_option": (
        'button[data-test="mybs-dropdown-item"]',
        By.CSS_SELECTOR,
    ),
    "ttl_input": ("ttl-input", By.ID),
    "ttl_time_unit_dropdown": ("timetolive-input", By.ID),
    "ttl_minute_time_unit_button": ("MIN-link", By.ID),
}

obc = {
    "create_project": ('//*[@id="yaml-create"]', By.XPATH),
    "project_name": ('input[id="input-name"]', By.CSS_SELECTOR),
    "save_project": ('button[data-test="confirm-action"]', By.CSS_SELECTOR),
    "Developer_dropdown": (
        'button[data-test-id="perspective-switcher-toggle"]',
        By.CSS_SELECTOR,
    ),
    "select_administrator": (
        "//a[contains(@class,'c-dropdown__menu-item')]"
        "//h2[contains(@class,'c-title') and contains(@class,'-m-md')][normalize-space()='Administrator'] | "
        "//h2[.='Administrator']/ancestor::button[contains(@class, 'c-menu__item')]",
        By.XPATH,
    ),
    "obc_menu_name": (
        "//*[@data-test='horizontal-link-Object Bucket Claims']"
        " | //a[normalize-space()='Object Bucket Claims']",
        By.XPATH,
    ),
    "storageclass_dropdown": ("sc-dropdown", By.ID),
    "storageclass_text_field": ("//input[@id='search-bar']", By.XPATH),
    "bucketclass_dropdown": ("bc-dropdown", By.ID),
    "bucketclass_text_field": (
        'input[placeholder="Select BucketClass"],input[class*="c-form-control"][class*="-m-search"], '
        'input[id="search-bar"], input[data-test="name-filter-input"]',
        By.CSS_SELECTOR,
    ),
    "resource_name": (
        '//td[@id="name"]//a[@class="co-resource-item__resource-name"]',
        By.XPATH,
    ),
    "default_bucketclass": ("noobaa-default-bucket-class-link", By.ID),
    "obc_name": ("obc-name", By.ID),
    "first_obc_link": ('a[class="co-resource-item__resource-name"]', By.CSS_SELECTOR),
    "delete_resource": (
        'li[id="Delete"] a[role="menuitem"], button[id="Delete"]',
        By.CSS_SELECTOR,
    ),
    "namespace_store_create": (
        "button[id='yaml-create']",
        By.CSS_SELECTOR,
    ),
    "namespace_store_name": ('input[id="ns-name"]', By.CSS_SELECTOR),
    # generated with AI Fallback
    "namespace_store_provider": (
        "//button[@data-test='namespacestore-provider'] | //div[@data-test='namespacestore-provider']//button",
        By.XPATH,
    ),
    # generated with AI Fallback
    "namespace_store_filesystem": (
        "//button[@id='Filesystem'] | //li[@id='Filesystem']",
        By.XPATH,
    ),
    "namespace_store_pvc_expand": ("//div[@id='pvc-name']//button", By.XPATH),
    "namespace_store_folder": ('input[id="folder-name"]', By.CSS_SELECTOR),
    "namespace_store_create_item": (
        'button[data-test="namespacestore-create-button"]',
        By.CSS_SELECTOR,
    ),
}

obc_4_21 = {
    "storageclass_dropdown": (
        "button[data-test='sc-dropdown']",
        By.CSS_SELECTOR,
    ),
    "bucketclass_dropdown": (
        "button[data-test='bc-dropdown']",
        By.CSS_SELECTOR,
    ),
}

pvc = {
    "select_openshift-storage_project": (
        'a[id="openshift-storage-link"]',
        By.CSS_SELECTOR,
    ),
    "pvc_create_button": ('button[data-test="item-create"]', By.CSS_SELECTOR),
    "pvc_storage_class_selector": (
        'button[data-test="storageclass-dropdown"]',
        By.CSS_SELECTOR,
    ),
    # works for ODF 4.14 and 4.15; OCP 4.14 and 4.15
    "storage_class_name": ('//button[@id="{}-link"]', By.XPATH),
    "ocs-storagecluster-ceph-rbd": (
        'a[id="ocs-storagecluster-ceph-rbd-link"], button[id="ocs-storagecluster-ceph-rbd-link"]',
        By.CSS_SELECTOR,
    ),
    "ocs-storagecluster-cephfs": (
        'a[id="ocs-storagecluster-cephfs-link"], button[id="ocs-storagecluster-cephfs-link"]',
        By.CSS_SELECTOR,
    ),
    "ocs-storagecluster-ceph-rbd-thick": (
        "a[id='ocs-storagecluster-ceph-rbd-thick-link'] div[class='text-muted small']",
        By.CSS_SELECTOR,
    ),
    "pvc_name": ('input[data-test="pvc-name"]', By.CSS_SELECTOR),
    "ReadWriteOnce": (
        'input[data-test="Single User (RWO)-radio-input"]',
        By.CSS_SELECTOR,
    ),
    "ReadWriteMany": (
        'input[data-test="Shared Access (RWX)-radio-input"]',
        By.CSS_SELECTOR,
    ),
    "ReadOnlyMany": ('input[data-test="Read Only (ROX)-radio-input"]', By.CSS_SELECTOR),
    "pvc_size": ('input[data-test="pvc-size"]', By.CSS_SELECTOR),
    "pvc_create": ('button[data-test="create-pvc"]', By.CSS_SELECTOR),
    "pvc_actions": ('button[data-test-id="actions-menu-button"]', By.CSS_SELECTOR),
    "pvc_delete": (
        'button[data-test-action="Delete PersistentVolumeClaim"]',
        By.CSS_SELECTOR,
    ),
    "confirm_pvc_deletion": ('button[data-test="confirm-action"]', By.CSS_SELECTOR),
    "search_pvc": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
    "clone_pvc": ("button[data-test-action='Clone PVC']", By.CSS_SELECTOR),
    "clone_name_input": ("//input[@aria-label='Clone PVC']", By.XPATH),
    "clone-btn": (
        'button[form="clone-pvc-form"], button[data-test="confirm-action"], #confirm-action',
        By.CSS_SELECTOR,
    ),
    "search-project": ("input[placeholder='Select project...']", By.CSS_SELECTOR),
    "test-project-link": ("//a[normalize-space()='{}']", By.XPATH),
    "expand_pvc": ("button[data-test-action='Expand PVC']", By.CSS_SELECTOR),
    "resize-value": ("//input[@name='requestSizeValue']", By.XPATH),
    "expand-btn": (
        'button[form="expand-pvc-form"], button[data-test="confirm-action"], #confirm-action',
        By.CSS_SELECTOR,
    ),
    "pvc-status": (
        "dd[data-test-id='pvc-status'] span[data-test='status-text']",
        By.CSS_SELECTOR,
    ),
    "expected-capacity": (
        "//dd[contains(text(),'{}') and @data-test='pvc-requested-capacity']",
        By.XPATH,
    ),
    "new-capacity": (
        "//dd[contains(text(),'{}') and @data-test-id='pvc-capacity']",
        By.XPATH,
    ),
    "access_mode_button": (
        "//button//*[contains(text(), 'RWO')]",
        By.XPATH,
    ),
    "access_rwx": ("//li//button//*[contains(text(), 'RWX')]", By.XPATH),
}

pvc_4_6 = {
    "pvc_create_button": ("#yaml-create", By.CSS_SELECTOR),
    "pvc_storage_class_selector": (
        "#storageclass-dropdown",
        By.CSS_SELECTOR,
    ),
    "ocs-storagecluster-ceph-rbd": (
        "a[id='ocs-storagecluster-ceph-rbd-link'] span[class='co-resource-item']",
        By.CSS_SELECTOR,
    ),
    "ocs-storagecluster-cephfs": (
        "a[id='ocs-storagecluster-cephfs-link'] span[class='co-resource-item']",
        By.CSS_SELECTOR,
    ),
    "pvc_name": ("#pvc-name", By.CSS_SELECTOR),
    "ReadWriteOnce": (
        "input[value='ReadWriteOnce']",
        By.CSS_SELECTOR,
    ),
    "ReadWriteMany": (
        "input[value='ReadWriteMany']",
        By.CSS_SELECTOR,
    ),
    "pvc_size": ("#request-size-input", By.CSS_SELECTOR),
    "pvc_create": ("#save-changes", By.CSS_SELECTOR),
    "pvc-status": (
        "dd[data-test-id='pvc-status'] span[data-test='status-text']",
        By.CSS_SELECTOR,
    ),
    "pvc_delete": (
        "button[data-test-action='Delete Persistent Volume Claim']",
        By.CSS_SELECTOR,
    ),
    "clone_name_input": ("//input[@value='{}']", By.XPATH),
}

pvc_4_7 = {
    "test-pvc-fs": ('a[data-test-id="test-pvc-fs"]', By.CSS_SELECTOR),
    "test-pvc-rbd": ("a[title='test-pvc-rbd']", By.CSS_SELECTOR),
    "Block": ("input[value='Block']", By.CSS_SELECTOR),
    "Filesystem": ("input[value='Filesystem']", By.CSS_SELECTOR),
    "search-project": ("input[placeholder='Select Project...']", By.CSS_SELECTOR),
}

pvc_4_8 = {
    "ReadWriteMany": ("input[value='ReadWriteMany']", By.CSS_SELECTOR),
    "pvc_actions": ("button[aria-label='Actions']", By.CSS_SELECTOR),
    "ReadWriteOnce": ("input[value='ReadWriteOnce']", By.CSS_SELECTOR),
    "test-pvc-fs": ("a[title='test-pvc-fs']", By.CSS_SELECTOR),
    "test-pvc-rbd-thick": ("a[title='test-pvc-rbd-thick']", By.CSS_SELECTOR),
    "resize-pending": (
        "div[class ='col-xs-4 col-sm-2 col-md-2'] span",
        By.CSS_SELECTOR,
    ),
    "search_pvc": ("input[placeholder='Search by name...']", By.CSS_SELECTOR),
    "test-storage-class": (
        "a[id='test-storage-class-link'] span[class='co-resource-item__resource-name']",
        By.CSS_SELECTOR,
    ),
    "pvc_storage_class": ("//*[text()='{}']", By.XPATH),
    "test-pvc-for-sc": ("a[title='test-pvc-for-sc']", By.CSS_SELECTOR),
}

pvc_4_9 = {
    "test-project-link": ("//span[contains(text(),'{}')]", By.XPATH),
    "search-project": ("input[placeholder='Select project...']", By.CSS_SELECTOR),
}

pvc_4_10 = {
    # similar to generic["test-project-link"]
    "test-project-link": (
        "//li[contains(@class, 'c-menu__list-item')]/descendant::*//*[contains(text(), '{}')]",
        By.XPATH,
    ),
}

pvc_4_12 = {
    "resize-value": ("//input[@data-test='pvc-expand-size-input']", By.XPATH),
}

pvc_4_14 = {
    # tested on both for 4.14 and 4.15
    "create_pvc_dropdown_item": (
        "//button[contains(@class, 'c-dropdown__menu-item') "
        "and contains(text(), 'With Form')]",
        By.XPATH,
    ),
}

pvc_4_19 = {
    "pvc_create_button": ('a[data-test="item-create"]', By.CSS_SELECTOR),
    "pvc_actions": ('button[data-test-id="actions-menu-button"]', By.CSS_SELECTOR),
    "pvc_delete": (
        'li[data-test-action="Delete PersistentVolumeClaim"]',
        By.CSS_SELECTOR,
    ),
    "clone_pvc": ("li[data-test-action='Clone PVC']", By.CSS_SELECTOR),
    "expand_pvc": ("li[data-test-action='Expand PVC']", By.CSS_SELECTOR),
    "expected-capacity": (
        "//dd[@data-test='pvc-requested-capacity']//div[text()='{}']",
        By.XPATH,
    ),
    "new-capacity": (
        "//dd[@data-test-id='pvc-capacity']//div[text()='{}']",
        By.XPATH,
    ),
}

pvc_4_21 = {
    "search_pvc": ("input[placeholder='Filter by name']", By.CSS_SELECTOR),
    "pvc_filter_dropdown_status": (
        "//div[contains(@class, 'pf-m-filter-group')]//button[.//span[normalize-space()='Status']]",
        By.XPATH,
    ),
    "pvc_filter_name_option": (
        "//li[.//span[normalize-space()='Name']]",
        By.XPATH,
    ),
}

storage_clients = {
    "generate_client_onboarding_ticket": (
        "//button[normalize-space()='Generate client onboarding token']",
        By.XPATH,
    ),
    "client_onboarding_token": (
        "//div[@class='odf-onboarding-modal__text-area']",
        By.XPATH,
    ),
    "close_token_modal": ("//button[@aria-label='Close']", By.XPATH),
}

page_nav = {
    "page_navigator_sidebar": ("page-sidebar", By.ID),
    "Home": ("//button[text()='Home']", By.XPATH),
    "overview_page": ("Overview", By.LINK_TEXT),
    "projects_page": ("Projects", By.LINK_TEXT),
    "search_page": ("Search", By.LINK_TEXT),
    "explore_page": ("Explore", By.LINK_TEXT),
    "events_page": ("Events", By.LINK_TEXT),
    "operators_or_ecosystem": (
        "//button[text()='Operators'] | //button[text()='Ecosystem']",
        By.XPATH,
    ),
    "operatorhub_page": ("OperatorHub", By.LINK_TEXT),
    "software_catalog": ("Software Catalog", By.LINK_TEXT),
    "installed_operators_page": ("Installed Operators", By.LINK_TEXT),
    "Storage": ("//button[text()='Storage']", By.XPATH),
    "persistentvolumes_page": ("PersistentVolumes", By.LINK_TEXT),
    "persistentvolumeclaims_page": ("PersistentVolumeClaims", By.LINK_TEXT),
    "storageclasses_page": ("StorageClasses", By.LINK_TEXT),
    "volumesnapshots_page": ("VolumeSnapshots", By.LINK_TEXT),
    "volumesnapshotclasses_page": ("VolumeSnapshotClasses", By.LINK_TEXT),
    "volumesnapshotcontents_page": ("VolumeSnapshotContents", By.LINK_TEXT),
    "volumeattributesclasses_page": ("VolumeAttributesClasses", By.LINK_TEXT),
    "buckets_tab": (
        "//a[normalize-space()='Object Buckets'] "
        "| //span[normalize-space()='Object Buckets']/.. "
        "| //span[normalize-space()='Buckets']/..",
        By.XPATH,
    ),
    "object_storage": ("//a[normalize-space()='Object Storage']", By.XPATH),
    "storage_consumers": ("//a[normalize-space()='Storage Consumers']", By.XPATH),
    "observe": ("//button[text()='Observe']", By.XPATH),
    "alerting_page": ("Alerting", By.LINK_TEXT),
    "metrics_page": ("Metrics", By.LINK_TEXT),
    "dashboards_page": ("Dashboards", By.LINK_TEXT),
    "Workloads": ("//button[text()='Workloads']", By.XPATH),
    "Pods": ("Pods", By.LINK_TEXT),
    "quickstarts": ('a[href="/quickstart"]', By.CSS_SELECTOR),
    "block_pool_link": (
        'a[data-test-id="horizontal-link-Block Pools"]',
        By.CSS_SELECTOR,
    ),
    "odf_tab": ("OpenShift Data Foundation", By.LINK_TEXT),
    "drop_down_projects": (
        'button[class*="c-menu-toggle co-namespace-dropdown__menu-toggle"]',
        By.CSS_SELECTOR,
    ),
    "choose_all_projects": ("//span[text()='All Projects']", By.XPATH),
    # show-default-projects works both for OCP 4.14 and 4.15
    "show-default-projects": (
        "[class*='c-switch__toggle']",
        By.CSS_SELECTOR,
    ),
    "storage_cluster": ("Storage cluster", By.LINK_TEXT),
}

page_nav_4_6 = {
    "persistentvolumeclaims_page": ("Persistent Volume Claims", By.LINK_TEXT),
}

page_nav_4_10 = {
    "odf_tab_new": ("Data Foundation", By.LINK_TEXT),
}

page_nav_4_14 = {
    "object_storage_page": ("Object storage", By.LINK_TEXT),
    "storageclients_page": ("Storage Clients", By.LINK_TEXT),
}

page_nav_4_20 = {
    "odf_tab_new": ("Data Foundation", By.LINK_TEXT),
    "storage_cluster": ("Storage cluster", By.LINK_TEXT),
    "external_systems_page": ("External systems", By.LINK_TEXT),
}

# FDF SAN UI Locators
FDF_SAN_LOCATORS = {
    # Connect to external storage button on External Systems page
    "connect_external_storage_button": (
        "//button[@data-test='configure-external-systems' or contains(text(), 'Connect external systems')]",
        By.XPATH,
    ),
    # Storage Area Network card clickable button (radio input is hidden behind the card)
    "san_radio_button": ("//button[@id='san-storage']", By.XPATH),
    # Next button in wizard
    "next_button": (
        "//button[contains(text(), 'Next') or .//span[contains(text(), 'Next')]]",
        By.XPATH,
    ),
    # Image registry URL input field
    "image_registry_url_input": (
        "//input["
        "@id='imageRegistryURL' or @name='imageRegistryURL'"
        " or @aria-label='Image registry URL'"
        " or @data-test='image-registry-url']",
        By.XPATH,
    ),
    # Image repository name input field
    "image_repository_name_input": (
        "//input["
        "@id='imageRepositoryName' or @name='imageRepositoryName'"
        " or @aria-label='Image repository name'"
        " or @data-test='image-repository-name']",
        By.XPATH,
    ),
    # Secret key dropdown toggle button
    "secret_key_dropdown": (
        "//button[@data-test='secret-key-dropdown']",
        By.XPATH,
    ),
    # All enabled options inside the Secret key dropdown.
    "secret_key_dropdown_options": (
        "//ul[@role='listbox' or @role='menu']"
        "//li[not(@aria-disabled='true')]"
        "//button",
        By.XPATH,
    ),
    # All nodes radio button
    "all_nodes_radio": ("//input[@id='use-all-nodes']", By.XPATH),
    # LUN table checkbox for row i — use @aria-label to anchor the table,
    "lun_table_checkbox": (
        "//table[@aria-label='LUNs table']//tbody//tr[{i}]//input[@type='checkbox']",
        By.XPATH,
    ),
    # LUN table second column (WWID) for row i
    "lun_table_row_id": (
        "//table[@aria-label='LUNs table']//tbody//tr[{i}]//td[2]",
        By.XPATH,
    ),
    # LUN group name input field
    "lun_group_name_input": (
        "//input[@id='lunGroupName' or @name='lunGroupName' or @placeholder='Enter LUN group name']",
        By.XPATH,
    ),
    # Connect and create button
    "connect_and_create_button": (
        "//button[@data-test='connect-and-create-san-system' "
        "or contains(text(), 'Connect and create') "
        "or contains(text(), 'Connect and Create')]",
        By.XPATH,
    ),
    # SAN storage page
    "san_storage_link": (
        "//a[normalize-space(text())='SAN_Storage' "
        "and contains(@href, '/odf/external-systems/scale.spectrum.ibm.com')]",
        By.XPATH,
    ),
}

SCALE_DASHBOARD_LOCATORS = {
    "scale_connection_green": (
        "//*[@data-test='Connection-health-item-icon']//*[@data-test='success-icon']",
        By.XPATH,
    ),
    # Row locator for a specific LUN group — anchored on td[1] (name column)
    "lun_group_row_by_name": (
        "//table//tbody//tr[contains(td[1], '{lun_group_name}')]",
        By.XPATH,
    ),
    # Status cell locator for a specific LUN group row.
    "lun_group_status_ok_by_name": (
        "//tr[contains(td[1], '{lun_group_name}')]"
        "//td[@data-label='Status' or position()=2]"
        "[text()='Healthy' or text()='OK' or text()='Connected'"
        " or .//*[text()='Healthy' or text()='OK' or text()='Connected']]",
        By.XPATH,
    ),
}

fusion_access_storage_cluster = {
    "fusion_access_for_san_nav": (
        "//a[normalize-space()='Fusion Access for SAN']",
        By.XPATH,
    ),
    "create_storage_cluster_btn": (
        "//button[normalize-space()='Create storage cluster']",
        By.XPATH,
    ),
    "node_row_checkboxes": (
        "//tbody//tr//input[@type='checkbox' and contains(@id,'node-')]",
        By.XPATH,
    ),
    "nodes_selected_summary": (
        "//*[contains(text(), 'nodes were selected')]",
        By.XPATH,
    ),
    "nodes_selected_with_disks": (
        "//*[contains(text(), 'nodes were selected') "
        "and not(contains(text(), 'sharing 0 disks'))]",
        By.XPATH,
    ),
    "submit_create_storage_cluster_btn": (
        "//button[normalize-space()='Create storage cluster']",
        By.XPATH,
    ),
}

# ---------------------------------------------------------------------------
# Fusion Access HA — Stretch Cluster UI locators  (RHSTOR-8877)
# ---------------------------------------------------------------------------
# Node-selection wizard table; the LUN table is shared with FDF_SAN_LOCATORS so
# both keep using @aria-label='LUNs table'.
_STRETCH_NODE_TABLE = "//table[@aria-label='Nodes table']"
_STRETCH_LUN_TABLE = "//table[@aria-label='LUNs table']"
# A node row, matched on the exact text of its name cell so that e.g.
# 'compute-1' never matches the 'compute-11' row.
_STRETCH_NODE_ROW_BY_NAME = (
    f"{_STRETCH_NODE_TABLE}//tbody//tr"
    "[normalize-space(td[@data-label='Name'])='{node_name}']"
)
_STRETCH_ROLE_DROPDOWN = "//button[@data-test='node-role-dropdown']"
# XPath 1.0 has no lower-case(); translate() is the portable way to compare text
# case-insensitively.
_XPATH_UPPER = "'ABCDEFGHIJKLMNOPQRSTUVWXYZ'"
_XPATH_LOWER = "'abcdefghijklmnopqrstuvwxyz'"
# PatternFly renders every <td> with a data-label equal to its column header.
_STRETCH_LUN_WWID_CELL = (
    f".//td[contains(translate(@data-label, {_XPATH_UPPER}, {_XPATH_LOWER}), 'wwid')]"
)

STRETCH_CLUSTER_LOCATORS = {
    "include_control_plane_toggle": (
        "//input[@id='include-control-plane-nodes']",
        By.XPATH,
    ),
    "stretch_cluster_toggle": ("//input[@id='stretch-cluster']", By.XPATH),
    "node_table": (_STRETCH_NODE_TABLE, By.XPATH),
    "node_table_rows": (f"{_STRETCH_NODE_TABLE}//tbody//tr", By.XPATH),
    # Cell locators relative to a node row element (use with row.find_element)
    # so a cell is always read from the row it belongs to, never by position.
    "node_row_name_cell": (".//td[@data-label='Name']", By.XPATH),
    "node_row_role_cell": (".//td[@data-label='Role']", By.XPATH),
    "node_role_cell_by_name": (
        f"{_STRETCH_NODE_ROW_BY_NAME}//td[@data-label='Role']",
        By.XPATH,
    ),
    "node_role_dropdown_by_name": (
        f"{_STRETCH_NODE_ROW_BY_NAME}{_STRETCH_ROLE_DROPDOWN}",
        By.XPATH,
    ),
    "node_role_dropdown_options": (
        "//ul[@role='listbox']//li//button",
        By.XPATH,
    ),
    "arbiter_node_role_dropdown": (
        _STRETCH_NODE_ROW_BY_NAME.replace("{node_name}", "{arbiter_node}")
        + _STRETCH_ROLE_DROPDOWN,
        By.XPATH,
    ),
    "no_arbiter_alert": (
        "//*[@role='alert']"
        f"[contains(translate(., {_XPATH_UPPER}, {_XPATH_LOWER}), 'arbiter')]",
        By.XPATH,
    ),
    "lun_discovery_table": (_STRETCH_LUN_TABLE, By.XPATH),
    "lun_discovery_rows": (f"{_STRETCH_LUN_TABLE}//tbody//tr", By.XPATH),
    # WWID cell relative to a LUN row element, matched on its column label.
    "lun_row_wwid_cell": (_STRETCH_LUN_WWID_CELL, By.XPATH),
    # All cells of a LUN row; only used when the WWID cell carries no label.
    "lun_row_cells": (".//td", By.XPATH),
    "lun_row_by_wwid": (
        f"{_STRETCH_LUN_TABLE}//tbody//tr"
        f"[{_STRETCH_LUN_WWID_CELL}[normalize-space()='{{wwid}}']]",
        By.XPATH,
    ),
}

acm_page_nav = {
    "Home": ("//button[text()='Home']", By.XPATH),
    "Welcome_page": ("Welcome", By.LINK_TEXT),
    "Overview_page": ("Overview", By.LINK_TEXT),
    "Infrastructure": (
        "//button[normalize-space()='Infrastructure' and contains(@class, 'c-nav__link')]",
        By.XPATH,
    ),
    "Clusters_page": ("Clusters", By.LINK_TEXT),
    "Bare_metal_assets_page": ("Bare metal assets", By.LINK_TEXT),
    "Automation_page": ("Automation", By.LINK_TEXT),
    "Infrastructure_environments_page": ("Infrastructure environments", By.LINK_TEXT),
    "Applications": ("Applications", By.LINK_TEXT),
    "Governance": ("Governance", By.LINK_TEXT),
    "Credentials": ("Credentials", By.LINK_TEXT),
    "Import_cluster": ("//*[text()='Import cluster']", By.XPATH),
    "Import_cluster_enter_name": ("clusterName", By.ID),
    "Import_mode": ('button[class*="c-select__toggle"]', By.CSS_SELECTOR),
    "choose_kubeconfig": ("//button[text()='Kubeconfig']", By.XPATH),
    "Kubeconfig_text": ("kubeConfigEntry", By.ID),
    "Submit_import": ("//button[text()='Import']", By.XPATH),
    "Acm_import_endswith_url": "import",
    "modal_dialog_close_button": ("//button[@aria-label='Close']", By.XPATH),
    "Policies": ("a[data-test-id='horizontal-link-Policies']", By.CSS_SELECTOR),
}
acm_page_nav_419 = {
    "Infrastructure": (
        "//button[normalize-space()='Infrastructure' and contains(@class, 'c-nav__link')]",
        By.XPATH,
    ),
    "click-local-cluster": (
        '//button[@data-test-id="cluster-dropdown-toggle"]//*[text()="local-cluster"]',
        By.XPATH,
    ),
    "all-clusters-view": ("//span[contains(text(),'All Clusters')]", By.XPATH),
    "Clusters_page": ("(//a[normalize-space()='Clusters'])[1]", By.XPATH),
    "click-admin-dropdown": (
        "//h2[normalize-space()='Administrator']",
        By.XPATH,
    ),
    "fleet-management-view": (
        "(//h2[normalize-space()='Fleet Management'])[1]",
        By.XPATH,
    ),
}

acm_page_nav_420 = {
    "click-admin-dropdown": (
        "//h2[normalize-space()='Administrator']",
        By.XPATH,
    ),
    "fleet-management-view": (
        "(//h2[normalize-space()='Fleet Management'])[1]",
        By.XPATH,
    ),
}

acm_configuration = {
    "cluster-sets": (
        "//a[normalize-space()='Cluster sets'] | //button[.//span[normalize-space()='Cluster sets']]",
        By.XPATH,
    ),
    "create-cluster-set": (
        "[class*='c-button'][class*='m-primary']",
        By.CSS_SELECTOR,
    ),
    "cluster-set-name": (
        "input[placeholder='Enter cluster set name']",
        By.CSS_SELECTOR,
    ),
    "click-create": ("button[type='submit']", By.CSS_SELECTOR),
    "click-manage-resource-assignments": (
        "//button[normalize-space()='Manage resource assignments']",
        By.XPATH,
    ),
    "select-all-assignments": ("input[aria-label='Select all']", By.CSS_SELECTOR),
    "click-local-cluster": (
        "//*[@data-ouia-component-type='PF4/TableRow']//td[2]//*[text()='local-cluster']",
        By.XPATH,
    ),
    "side_navigation_toggle": ("#nav-toggle", By.CSS_SELECTOR),
    "search-cluster": ("//input[@placeholder='Search']", By.XPATH),
    "select-first-checkbox": ("input[name='checkrow0']", By.CSS_SELECTOR),
    "clear-search": ("//*[name()='path' and contains(@d,'M242.72 25')]", By.XPATH),
    "review-btn": (
        "[class*='c-button'][class*='m-primary']",
        By.CSS_SELECTOR,
    ),
    "confirm-btn": ("button[type='submit']", By.CSS_SELECTOR),
    "cluster-set-status": (
        "//span[contains(@class,'c-modal-box__title-text')]",
        By.XPATH,
    ),
    "submariner-tab": (
        "//a[normalize-space()='Submariner add-ons'] | //button[.//span[normalize-space()='Submariner add-ons']]",
        By.XPATH,
    ),
    "install-submariner-btn": (
        "//button[normalize-space()='Install Submariner add-ons']",
        By.XPATH,
    ),
    "target-clusters": ("input[placeholder='Select clusters']", By.CSS_SELECTOR),
    "cluster-name-selection": ("//button[normalize-space()='{}']", By.XPATH),
    "next-btn": (
        "[class*='c-button'][class*='m-primary']",
        By.CSS_SELECTOR,
    ),
    "nat-t-checkbox": ("input[type='checkbox']", By.CSS_SELECTOR),
    "gateway-count-btn": ("//button[@aria-label='Plus']", By.XPATH),
    "check-globalnet": ("//div[normalize-space()='True']", By.XPATH),
    "install-btn": (
        "[class*='c-button'][class*='m-primary'][class*='m-progress']",
        By.CSS_SELECTOR,
    ),
    "connection-status-1": (
        "(//button[@type='button'][normalize-space()='Healthy'])[1]",
        By.XPATH,
    ),
    "connection-status-2": (
        "(//button[@type='button'][normalize-space()='Healthy'])[3]",
        By.XPATH,
    ),
    "agent-status-1": (
        "(//button[@type='button'][normalize-space()='Healthy'])[2]",
        By.XPATH,
    ),
    "agent-status-2": (
        "(//button[@type='button'][normalize-space()='Healthy'])[4]",
        By.XPATH,
    ),
    "node-label-1": (
        "(//button[@type='button'][normalize-space()='Nodes labeled'])[1]",
        By.XPATH,
    ),
    "node-label-2": (
        "(//button[@type='button'][normalize-space()='Nodes labeled'])[2]",
        By.XPATH,
    ),
    "cluster-set-selection": ("//a[normalize-space()='{}']", By.XPATH),
    "cc_create_cluster": ("//button[@id='createCluster']", By.XPATH),
    "cc_create_cluster_index_xpath": (
        "(//button[normalize-space()='Create cluster'])[1]",
        By.XPATH,
    ),
    "cc_provider_vmware_vsphere": (
        "//div[contains(text(),'VMware vSphere')]",
        By.XPATH,
    ),
    "cc_cluster_name": ("//input[@id='eman']", By.XPATH),
    "cc_base_dns_domain": ("//input[@id='baseDomain']", By.XPATH),
    "cc_openshift_release_image": ("//input[@id='imageSet']", By.XPATH),
    "cc_vsphere_network_name": ("//input[@id='networkType']", By.XPATH),
    "cc_api_vip": ("//input[@id='apiVIP']", By.XPATH),
    "cc_ingress_vip": ("//input[@id='ingressVIP']", By.XPATH),
    "cc_next_page_button": ("//button[normalize-space()='Next']", By.XPATH),
    "cc_create_button": ("//button[normalize-space()='Create']", By.XPATH),
    "cc_cluster_details": ("//div[contains(text(),'Cluster details')]", By.XPATH),
    "cc_node_pools": ("//div[contains(text(),'Node pools')]", By.XPATH),
    "cc_networks": ("//div[contains(text(),'Networks')]", By.XPATH),
    "cc_proxy": ("//div[contains(text(),'Proxy')]", By.XPATH),
    "cc_review": ("//button[normalize-space()='Review']", By.XPATH),
    "cc_infrastructure_provider_creds_dropdown": (
        "input[placeholder='Select a credential']",
        By.CSS_SELECTOR,
    ),
    "cc_infrastructure_provider_creds_select_creds": (
        "//button[normalize-space()='{}']",
        By.XPATH,
    ),
    "cc_provider_credentials": ("//div[@id='add-provider-connection']", By.XPATH),
    "cc_provider_creds_vsphere": (
        "//div[@id='vmw']//div[contains(@class,'c-tile__header') and contains(@class,'-m-stacked')]",
        By.XPATH,
    ),
    "cc_provider_creds_vsphere_cred_name": ("//input[@id='credentialsName']", By.XPATH),
    "cc_provider_creds_vsphere_cred_namespace": (
        "//input[@id='namespaceName-input-toggle-select-typeahead']",
        By.XPATH,
    ),
    "cc_provider_creds_default_namespace": (
        "//button[normalize-space()='default']",
        By.XPATH,
    ),
    "cc_provider_creds_vsphere_base_dns": ("//input[@id='baseDomain']", By.XPATH),
    "cc_provider_creds_vsphere_vcenter_server": ("//input[@id='vCenter']", By.XPATH),
    "cc_provider_creds_vsphere_username": ("//input[@id='username']", By.XPATH),
    "cc_provider_creds_vsphere_password": ("//input[@id='password']", By.XPATH),
    "cc_provider_creds_vsphere_rootca": ("//textarea[@id='cacertificate']", By.XPATH),
    "cc_provider_creds_vsphere_clustername": ("//input[@id='cluster']", By.XPATH),
    "cc_provider_creds_vsphere_dc": ("//input[@id='datacenter']", By.XPATH),
    "cc_provider_creds_vsphere_datastore": (
        "//input[@id='defaultDatastore']",
        By.XPATH,
    ),
    "cc_provider_creds_vsphere_pullsecret": ("//textarea[@id='pullSecret']", By.XPATH),
    "cc_provider_creds_vsphere_ssh_privkey": (
        "//textarea[@id='ssh-privatekey']",
        By.XPATH,
    ),
    "cc_provider_creds_vsphere_ssh_pubkey": (
        "//textarea[@id='ssh-publickey']",
        By.XPATH,
    ),
    "cc_provider_creds_vsphere_add_button": (
        "//button[normalize-space()='Add']",
        By.XPATH,
    ),
    "cc_cluster_status_page_download_config_dropdown": (
        "//button[@id='download-configuration']",
        By.XPATH,
    ),
    "cc_cluster_status_page_download_install_config": (
        "//a[normalize-space()='install-config']",
        By.XPATH,
    ),
    "cc_cluster_status_page_status": (
        "//button[normalize-space()={}]",
        By.XPATH,
    ),
    "cc_cluster_status_page_status_failed": (
        "//button[normalize-space()='Failed']",
        By.XPATH,
    ),
    "cc_cluster_status_page_status_creating": (
        "//button[normalize-space()='Creating']",
        By.XPATH,
    ),
    "cc_cluster_status_page_status_ready": (
        "//button[normalize-space()='Ready']",
        By.XPATH,
    ),
    "cc_cluster_status_page_download_config_kubeconfig": (
        "//a[normalize-space()='kubeconfig']",
        By.XPATH,
    ),
    "cc_table_entry": ("//a[normalize-space()='{}']", By.XPATH),
    "cc_cluster_details_page": ("//div[text()='Details']", By.XPATH),
    "cc_cluster_status_text": ("//span[text()='Status']", By.XPATH),
    "cc_details_toggle_icon": (
        "//span[contains(@class, 'c-card__header-toggle-icon')]",
        By.XPATH,
    ),
    "cc_deployment_yaml_toggle_button": (
        "//span[contains(@class, 'c-switch__toggle')]",
        By.XPATH,
    ),
    "cc_yaml_editor": ("//div[@class='yamlEditorContainer']", By.CSS_SELECTOR),
    "cc_install_config_tab": ("//a[normalize-space()='install-config']", By.XPATH),
    # Action button name format: '<cluster-name>-actions'
    "cc_delete_cluster_action_dropdown": ("//button[@id='{}']", By.XPATH),
    "cc_destroy_cluster": ("//a[normalize-space()='Destroy cluster']", By.XPATH),
    "cc_destroy_cluster_confirm_textbox": ("//input[@id='confirm']", By.XPATH),
    "cc_destroy_button": ("//button[normalize-space()='Destroy']", By.XPATH),
    "cc_cluster_destroying": ("//button[normalize-space()='Destroying']", By.XPATH),
    # Destroy in progress text = '<cluster-name> is being destroyed'
    "cc_cluster_being_destroyed_heading": (
        "//h4[normalize-space()='{} is being destroyed']",
        By.XPATH,
    ),
    "cc_destroy_cluster_back_to_clusters_button": (
        "//button[normalize-space()='Back to clusters']",
        By.XPATH,
    ),
}

acm_ui_specific = {
    "acm_2_5": {
        "cc_create_cluster_endswith_url": "create",
    },
    "acm_2_4": {"cc_create_cluster_endswith_url": "create-cluster"},
}

acm_configuration_4_11 = {
    "install-submariner-btn": ("install-submariner", By.ID),
    "nat-t-checkbox": ("natt-enable", By.ID),
}

acm_configuration_4_12 = {
    "click-local-cluster": ("//a[text()='local-cluster']", By.XPATH),
    # works for OCP 4.12 to 4.15
    "all-clusters_dropdown": (
        "//a[normalize-space()='All Clusters'] | "
        "//span[contains(@class, 'c-menu-toggle__text') "
        "and normalize-space()='All Clusters']/..",
        By.XPATH,
    ),
    # works for OCP 4.12 to 4.15
    "all-clusters_dropdown_item": (
        "//span[contains(@class, 'c-menu__item-text') and text()='All Clusters']/..",
        By.XPATH,
    ),
    # works for OCP 4.12 to 4.20
    "local-cluster_dropdown": (
        "//h2[text()='local-cluster'] | "
        "//span[contains(@class, 'c-menu-toggle__text') "
        "and text()='local-cluster']/.. | "
        "//h2[normalize-space()='Fleet Management']",
        By.XPATH,
    ),
    # works for OCP 4.12 to 4.20
    "local-cluster_dropdown_item": (
        "//span[contains(@class, 'c-menu__item-text') and text()='local-cluster']/.. | "
        "//h2[normalize-space()='Administrator']",
        By.XPATH,
    ),
    "cluster_status_check": ('//button[normalize-space()="{}"]', By.XPATH),
    "cluster_name": ("//a[normalize-space()='{}']", By.XPATH),
    "clusters-page": ("a[class*='c-breadcrumb__link']", By.CSS_SELECTOR),
    "nodes-tab": ("//a[normalize-space()='Nodes']", By.XPATH),
    "data-services": ("//button[normalize-space()='Data Services']", By.XPATH),
    "disaster-recovery": ("//a[normalize-space()='Disaster recovery']", By.XPATH),
    "replication-policy": ("//td[@id='replicationPolicy']", By.XPATH),
    "disaster-recovery-overview": (
        "a[data-test-id='horizontal-link-Overview']",
        By.CSS_SELECTOR,
    ),
    "dr-topology-tab": (
        "//a[@data-test-id='horizontal-link-Topology']",
        By.XPATH,
    ),
    "dr-topology-cluster-name": (
        "//*[@data-type='cluster-node'][.//*[normalize-space()='{}']]",
        By.XPATH,
    ),
    "dr-topology-cluster-click": (
        "//*[@data-type='cluster-node']"
        "[.//*[normalize-space()='{}']]"
        "//*[contains(@class,'pf-topology__node__background')]",
        By.XPATH,
    ),
    "dr-topology-sidebar-details-tab": (
        "//span[normalize-space()='Details']",
        By.XPATH,
    ),
    "dr-topology-sidebar-application-details-tab": (
        "//*[contains(text(), 'Application Details')]",
        By.XPATH,
    ),
    "dr-topology-sidebar-cluster-name": (
        "//dt[normalize-space()='Name']/following-sibling::dd"
        "//*[normalize-space()='{}']",
        By.XPATH,
    ),
    "dr-topology-sidebar-close": (
        "//button[@aria-label='Close']",
        By.XPATH,
    ),
    "dr-topology-policy-name": (
        "//*[@data-type='pairing-box'][.//*[normalize-space()='{}']]",
        By.XPATH,
    ),
    "dr-topology-policy-click": (
        "//*[contains(@class,'topology__group__label')]"
        "//*[contains(text(), '{}')]/..",
        By.XPATH,
    ),
    "dr-topology-sidebar-policy-name": (
        "//dt[normalize-space()='Name']/following-sibling::dd"
        "//*[normalize-space()='{}']",
        By.XPATH,
    ),
    "dr-topology-sidebar-connected-cluster": (
        "//dt[normalize-space()='Connected clusters']/following-sibling::dd"
        "//*[contains(text(), '{}')]",
        By.XPATH,
    ),
    "dr-topology-sidebar-scheduling-interval": (
        "//dt[normalize-space()='Scheduling interval']/following-sibling::dd"
        "//*[normalize-space()='{}']",
        By.XPATH,
    ),
    "dr-topology-search": (
        "//input[@placeholder='Search']",
        By.XPATH,
    ),
    "dr-topology-search-reset": (
        "//button[@aria-label='Reset']",
        By.XPATH,
    ),
    "dr-topology-filter-toggle": (
        "//button[contains(.,'Cluster name') or contains(.,'Policy')]",
        By.XPATH,
    ),
    "dr-topology-filter-selected": (
        "//button[contains(.,'{}')]",
        By.XPATH,
    ),
    "dr-topology-filter-option": (
        "//li//*[normalize-space()='{}']",
        By.XPATH,
    ),
    "dr-topology-drpc-click": (
        "//*[contains(@class,'topology__node__label')]"
        "[.//*[contains(text(),'{}')]]"
        "[ancestor::*[.//*[contains(text(),'{}')]]]/..",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-table-header-name": (
        "//th[normalize-space()='Name']",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-table-header-dr-status": (
        "//th[normalize-space()='DR Status']",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-table-header-policy": (
        "//th[normalize-space()='Policy']",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-row": (
        "//tr[.//*[contains(text(), '{}')]]",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-row-name": (
        "//tr[.//*[normalize-space()='{}']]/td[1]",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-row-status": (
        "//tr[.//*[normalize-space()='{}']]/td[2]",
        By.XPATH,
    ),
    "dr-topology-sidebar-app-row-policy": (
        "//tr[.//*[normalize-space()='{}']]/td[3]",
        By.XPATH,
    ),
    "drpolicy-status": ("//*[text()='Validated']", By.XPATH),
    "workload-name": ('//*[text()="{}"]', By.XPATH),
    "search-bar": (
        "//input[contains(@class, 'c-text-input-group__text-input')]",
        By.XPATH,
    ),
    "apply-filter": ("//div[@class='c-select']", By.XPATH),
    "clear-filter": (
        "(//button[@type='button'][normalize-space()='Clear all filters'])[2]",
        By.XPATH,
    ),
    "sub-checkbox": ("#type-subscription", By.CSS_SELECTOR),
    "appset-checkbox": ("#type-appset", By.CSS_SELECTOR),
    "kebab-action": (
        "//button[contains(@class,'c-dropdown__toggle') and contains(@class,'-m-plain')]",
        By.XPATH,
    ),
    "failover-app": ("//button[normalize-space()='Failover application']", By.XPATH),
    "relocate-app": ("//button[normalize-space()='Relocate application']", By.XPATH),
    "delete-app": ("//button[normalize-space()='Delete application']", By.XPATH),
    "remove-app-resources": (".//*[@id='remove-app-resources']", By.XPATH),
    "delete": (
        "//button[@type='button'][contains(@class,'c-button') and contains(@class,'-m-danger')]",
        By.XPATH,
    ),
    "no-results-found": ("//*[text()='No results found']", By.XPATH),
    "policy-dropdown": ("#drPolicy-selection", By.CSS_SELECTOR),
    "select-policy": ('//*[text()="{}"]', By.XPATH),
    "target-cluster-dropdown": (
        "//button[@data-test='target-cluster-dropdown-toggle']",
        By.XPATH,
    ),
    "failover-preferred-cluster-name": ("//button[text()='{}']", By.XPATH),
    "operation-readiness": ("//*[contains(text(), 'Ready')]", By.XPATH),
    "peer-ready": ("//i[normalize-space()='Peer ready']", By.XPATH),
    "initiate-action": ("#modal-intiate-action", By.CSS_SELECTOR),
    "close-action-modal": ("//button[normalize-space()='Close']", By.XPATH),
    "close-action-modal-page": ("//*[text()='Close']", By.XPATH),
    "title-alert-after-action": ("//h4[contains(@class, 'alert__title')]", By.XPATH),
    "clear-filters": (
        "(//button[@type='button'][normalize-space()='Clear all filters'])[2]"
    ),
    "data-policy-hyperlink": (
        "1 policy",
        By.LINK_TEXT,
    ),
    "view-more-details": ("//button[@data-test='status-modal-link']", By.XPATH),
    "action-status-failover": ("//*[text()='Failed']", By.XPATH),
    "action-status-relocate": ('//*[text()="Relocated"]', By.XPATH),
    "create-cluster-set": ("//button[@id='createClusterSet']", By.XPATH),
    "review-btn": ("//button[@id='save']", By.XPATH),
    "next-btn": (
        "//button[contains(@class,'c-button') and contains(@class,'-m-primary')]",
        By.XPATH,
    ),
    "acm_nav_sidebar": (
        "//*[@data-test-id='acm-perspective-nav'] | "
        "//*[(contains(@class,'nav__list') and contains(@class,'oc-perspective-nav'))]",
        By.XPATH,
    ),
    "2-healthy-dr-clusters": (
        "div[class='co-status-card__health-item text-muted mco-dashboard__statusText--margin'] "
        "div span[class='co-status-card__health-item-text']",
        By.CSS_SELECTOR,
    ),
    "1-with-issues": (
        "div[class='co-status-card__health-item text-muted'] div span[class='co-status-card__health-item-text']",
        By.CSS_SELECTOR,
    ),
    "cluster-operator-status": (
        "div[data-status-id='Cluster operator-secondary-status'] "
        "small[class='co-status-card__health-item-text text-muted']",
        By.CSS_SELECTOR,
    ),
    "peer-connection": (
        "span[class='co-icon-and-text text-muted'] span[data-test='status-text']",
        By.CSS_SELECTOR,
    ),
    "total-vol-count": (
        "//div[contains(@class,'l-grid__item') and contains(@class,'m-10-row') and contains(@class,'m-12-col-on-sm') "
        "and contains(@class,'m-9-col-on-lg')]//h1",
        By.XPATH,
    ),
}

acm_configuration_4_13 = {
    **acm_configuration_4_12,
}

acm_configuration_4_14 = {
    **acm_configuration_4_13,
    "submariner-custom-subscription": ("isCustomSubscription", By.ID),
    "submariner-custom-source": ("source", By.ID),
    "submariner-custom-channel": ("channel", By.ID),
}

acm_configuration_4_16 = {
    "all-clusters-view": ("button[class*='c-menu__item']", By.CSS_SELECTOR),
    "all-clusters-view-on-acm": (
        "(//span[contains(@class,'menu-toggle__text')])[1]",
        By.XPATH,
    ),
    "managed_app_count": (
        "div[class*='l-gallery'][class*='m-gutter'] p[class='text-muted']",
        By.CSS_SELECTOR,
    ),
    "total_app_count": (
        "div[class*='l-grid__item'][class*='m-3-row'][class*='m-12-col-on-sm'][class*='m-8-col-on-lg'] "
        "div:nth-child(2) p:nth-child(2)",
        By.CSS_SELECTOR,
    ),
    "cluster-dropdown": ("//input[@placeholder='Select a cluster']", By.XPATH),
    "cluster": ("//button[normalize-space()='{}']", By.XPATH),
    "cluster-health-status": (
        "div[data-status-id='Cluster health-secondary-status'] "
        "small[class='co-status-card__health-item-text text-muted']",
        By.CSS_SELECTOR,
    ),
    "cluster-operator-health-status": (
        "div[data-status-id='Operators health-secondary-status'] "
        "small[class='co-status-card__health-item-text text-muted']",
        By.CSS_SELECTOR,
    ),
    "app-dropdown": (
        "//span[normalize-space()='Application: All Application']",
        By.XPATH,
    ),
    "app-name-1": (
        "(//span[contains(@class, 'c-menu__item-text')][normalize-space()='busybox-1'])[1]",
        By.XPATH,
    ),
    "app-name-2": (
        "(//span[contains(@class, 'c-menu__item-text')][normalize-space()='busybox-1'])[2]",
        By.XPATH,
    ),
}

acm_configuration_4_18 = {
    "click-local-cluster": (
        '//button[@data-test-id="cluster-dropdown-toggle"]//*[text()="local-cluster"]',
        By.XPATH,
    ),
    "all-clusters-view": ("//span[contains(text(),'All Clusters')]", By.XPATH),
    "Clusters_page": (
        "a[data-test='nav'][href='/multicloud/infrastructure/clusters']",
        By.CSS_SELECTOR,
    ),
    "inconsistent-warning-alert": (
        "//h4[contains(@class, 'alert__title')]",
        By.XPATH,
    ),
    "cancel-action-modal": ("#modal-cancel-action", By.CSS_SELECTOR),
    "clear-filter": (
        "//div[contains(@class, 'toolbar__content') and contains(@class, 'm-chip-container')]"
        "//div[contains(@class, 'toolbar__item')]//button[@type='button']",
        By.XPATH,
    ),
    "apply-filter": ("//div[contains(@class, 'c-select')]", By.XPATH),
    "kebab-action": (
        "(//td[contains(@class,'c-table__td') and contains(@class,'c-table__action')]//button)[1]",
        By.XPATH,
    ),
    "failover-app": (
        "//span[contains(text(),'Failover application')]",
        By.XPATH,
    ),
    "relocate-app": (
        "//span[contains(text(),'Relocate application')]",
        By.XPATH,
    ),
    "close-action-modal": ("button[aria-label='Close']", By.CSS_SELECTOR),
    "warning-alert": ("//*[@id='alert-toggle-warning']", By.XPATH),
    "critical-alert": ("//*[@id='alert-toggle-critical']", By.XPATH),
    "volsyncdelaywarningalert1": (
        "(//span[@class='mco-status-card__alert-item-header'][normalize-space()='VolumeSynchronizationDelay'])[1]",
        By.XPATH,
    ),
    "volsyncdelaywarningalert2": (
        "(//span[@class='mco-status-card__alert-item-header'][normalize-space()='VolumeSynchronizationDelay'])[2]",
        By.XPATH,
    ),
    "volsyncdelayalert1": (
        "(//span[@class='mco-status-card__alert-item-header'])[1]",
        By.XPATH,
    ),
    "volsyncdelayalert2": (
        "(//span[@class='mco-status-card__alert-item-header'])[2]",
        By.XPATH,
    ),
    "disconnected-checkbox": ("//input[@id='isAirGappedDeployment']", By.XPATH),
    "pending-cleanup-alert": (
        f"//span[@class='mco-status-card__alert-item-header']"
        f"[normalize-space()='{constants.ALERT_APPLICATION_CLEANUP_PENDING}']",
        By.XPATH,
    ),
    "pending-cleanup-alert-drpc-message": (
        "//span[contains(text(), \"DRPC '{}' in namespace '{}' requires manual cleanup\")]",
        By.XPATH,
    ),
}

acm_configuration_4_19 = {
    "replication-policy": ("//td[@data-label='replicationPolicy']", By.XPATH),
    "clear-search": ("//button[@aria-label='Reset']", By.XPATH),
    "install-submariner-btn": (
        "//a[@id='install-submariner'] | //button[@id='install-submariner']",
        By.XPATH,
    ),
    "nat-t-checkbox": ("//input[@id='natt-enable']", By.XPATH),
    "vms_page": (
        "//a[@data-test='nav' and normalize-space()='Virtual machines']",
        By.XPATH,
    ),
    "remove-existing-filter": (
        "button[aria-label='Clear button for chips and input']",
        By.CSS_SELECTOR,
    ),
    "filter-vms": ("input[placeholder='Filter VirtualMachines']", By.CSS_SELECTOR),
    "filter-with-name": (
        "(//span[contains(@class, 'c-menu__item-text')][normalize-space()='name'])[1]",
        By.XPATH,
    ),
    "filter-vms-2": ("input[aria-label='Search input']", By.CSS_SELECTOR),
    "filter-with-namespace": (
        "//span[contains(text(),'namespace')]",
        By.XPATH,
    ),
    "vm-namespace": ("//span[contains(text(),'{}')]", By.XPATH),
    "vm_name": ("//span[contains(text(),'{}')]", By.XPATH),
    "click-forward-arrow": (
        "//button[@id='run-search-button']//*[name()='svg']",
        By.XPATH,
    ),
    "vm-status": ("(//button[@type='button'][normalize-space()='Running'])", By.XPATH),
    "vm-kebab-menu": ("button[aria-label='Actions']", By.CSS_SELECTOR),
    "manage-dr": ("//span[contains(text(),'Manage disaster recovery')]", By.XPATH),
    "enroll-vm": ("button[aria-label='Empty Page']", By.CSS_SELECTOR),
    "name-input-btn": ("#name-input", By.CSS_SELECTOR),
    "vm-page-next-btn": ("button[type='submit']", By.CSS_SELECTOR),
    "dr-policy": ("[id*='select-toggle-id']", By.CSS_SELECTOR),
    "select-policy": (
        "(//span[contains(@class, 'c-select__menu-item-main')])[1]",
        By.XPATH,
    ),
    "selected-protection-type": ("//div[normalize-space()='{}']", By.XPATH),
    "assign": ("button[type='submit']", By.CSS_SELECTOR),
    "conf-msg": ('//h4[text()="New policy assigned to application"]', By.XPATH),
    "close-page": ("button[aria-label='Close']", By.CSS_SELECTOR),
    "select-shared": ("#shared-vm-protection", By.CSS_SELECTOR),
    "select-drpc": ("input[name='radioGroup']", By.CSS_SELECTOR),
}

acm_configuration_4_20 = {
    "admin-dropdown": (
        "(//h2[normalize-space()='Administrator'])[1]",
        By.XPATH,
    ),
    "submariner-custom-source": ("//input[@id='source']", By.XPATH),
    "submariner-custom-channel": ("//input[@id='channel']", By.XPATH),
    "apply-filter": ("(//button[@id='acm-table-filter-select-undefined'])", By.XPATH),
    "clear-filter": (
        "(//button[@type='button'][normalize-space()='Clear all filters'])",
        By.XPATH,
    ),
    "kebab-action": ("//button[@aria-label='Actions']", By.XPATH),
    "select-dr-policy": ('//*[text()="{}"]', By.XPATH),
    "switch-perspective": (
        "//button[@data-test-id='perspective-switcher-toggle']",
        By.XPATH,
    ),
    "fleet-virtual": ("//h2[text()='Fleet Virtualization']", By.XPATH),
    "nav-bar-vms-page": ("//a[@data-test-id='virtualmachines-nav-item']", By.XPATH),
    "all-clusters": ("//button[text()='All clusters']", By.XPATH),
    "managed-cluster-name": ("//button[text()='{}']", By.XPATH),
    "cnv-workload-namespace": ("//button[text()='{}']", By.XPATH),
    "cnv-vm-name": ('//a[@data-test-id="{}"]', By.XPATH),
    "vm-actions": ('//div[@data-test="actions-dropdown"]', By.XPATH),
    "azure_base_domain_resource_group": (
        "//input[@id='baseDomainResourceGroupName']",
        By.XPATH,
    ),
    "azure_client_id": ("//input[@id='clientId']", By.XPATH),
    "azure_client_secret": ("//input[@id='clientSecret']", By.XPATH),
    "azure_subscription_id": ("//input[@id='subscriptionId']", By.XPATH),
    "azure_tenent_id": ("//input[@id='tenantId']", By.XPATH),
    "submariner_addon_azure_page": (
        "//*[contains(text(), 'on Microsoft Azure')]",
        By.XPATH,
    ),
}

acm_configuration_4_21 = {
    "vm-actions": ('//button[@data-test="actions-dropdown"]', By.XPATH),
    "dr-policy": (
        "//button[@aria-label='Typeahead single select']",
        By.XPATH,
    ),
    "select-policy": (
        "//div[@id='dr-policy-dropdown']",
        By.XPATH,
    ),
    "vm-page-next-btn": (
        "//button[contains(@class, 'c-button pf-m-primary pf-m-progress') and contains(text(), 'Next')]",
        By.XPATH,
    ),
    "assign": (
        "//button[contains(@class, 'c-button pf-m-primary pf-m-progress') and contains(text(), 'Assign')]",
        By.XPATH,
    ),
}

acm_configuration_4_22 = {
    "perspective-switcher-toggle": (
        "//*[@data-test-id='perspective-switcher-toggle']",
        By.XPATH,
    ),
    "all-clusters_dropdown_item": (
        "//button[@role='option'][normalize-space()='Fleet management'] | "
        "//button[@role='option'][normalize-space()='All Clusters']",
        By.XPATH,
    ),
    "local-cluster_dropdown_item": (
        "//button[@role='option'][normalize-space()='local-cluster'] | "
        "//button[@role='option'][normalize-space()='Core platform']",
        By.XPATH,
    ),
    "local-cluster_dropdown": (
        "//h2[normalize-space()='Administrator'] | "
        "//*[@data-test-id='perspective-switcher-toggle']//h2[normalize-space()='Core platform']",
        By.XPATH,
    ),
    "click-local-cluster": (
        '//td[@data-label="Name"]//span[text()="local-cluster"]',
        By.XPATH,
    ),
    "all-clusters-view": (
        "//nav[@aria-label='Breadcrumb']//a[contains(@href,'/multicloud/infrastructure/clusters')]",
        By.XPATH,
    ),
    "cluster-set-name": (
        "//input[@id='clusterSetName']",
        By.XPATH,
    ),
    "next-btn": (
        "//button[span[normalize-space()='Next']]",
        By.XPATH,
    ),
    "install-btn": (
        "//button[normalize-space()='Install']",
        By.XPATH,
    ),
    "cluster-set-status": (
        "//div[@role='dialog']//h2[normalize-space()]",
        By.XPATH,
    ),
    "click-manage-resource-assignments": (
        "//button[.//*[normalize-space()='Manage resource assignments']]",
        By.XPATH,
    ),
    "search-cluster": (
        "//input[@aria-label='Search input']",
        By.XPATH,
    ),
    "clear-search": ("//button[@aria-label='Reset']", By.XPATH),
    "submariner-tab": (
        "//button[.//*[normalize-space()='Submariner add-ons']]",
        By.XPATH,
    ),
    "target-clusters": (
        "//input[@placeholder='Select clusters']",
        By.XPATH,
    ),
    "select-cluster-checkbox": (
        "//tr[.//td[@data-label='Name']//*[normalize-space()='{0}']]//input[@type='checkbox']",
        By.XPATH,
    ),
    "cluster-name-selection": (
        "//button[.//*[normalize-space()='{0}']]",
        By.XPATH,
    ),
    "gateway-count-btn": (
        "//div[@id='gateways']//button[@aria-label='Plus']",
        By.XPATH,
    ),
    "connection-status-1": (
        "(//button[@type='button'][.//*[normalize-space()='Healthy']])[1]",
        By.XPATH,
    ),
    "connection-status-2": (
        "(//button[@type='button'][.//*[normalize-space()='Healthy']])[3]",
        By.XPATH,
    ),
    "agent-status-1": (
        "(//button[@type='button'][.//*[normalize-space()='Healthy']])[2]",
        By.XPATH,
    ),
    "agent-status-2": (
        "(//button[@type='button'][.//*[normalize-space()='Healthy']])[4]",
        By.XPATH,
    ),
    "node-label-1": (
        "(//button[@type='button'][.//*[normalize-space()='Nodes labeled']])[1]",
        By.XPATH,
    ),
    "node-label-2": (
        "(//button[@type='button'][.//*[normalize-space()='Nodes labeled']])[2]",
        By.XPATH,
    ),
}

acm_configuration_5_0 = {
    "dr-policies-tab": ("a[data-test='horizontal-link-Policies']", By.CSS_SELECTOR),
    "dr-create-policy-btn": ("//button[.//span[text()='Create DRPolicy']]", By.XPATH),
    "dr-cluster-checkbox": (
        "//tr[.//td[@data-label='Managed Cluster'][normalize-space(.)='{0}']]//input[@type='checkbox']",
        By.XPATH,
    ),
    "dr-prerequisites-met": (
        "//h4[contains(text(),'All disaster recovery prerequisites met')]",
        By.XPATH,
    ),
    "dr-submariner-healthy": (
        "//span[@data-test='status-text'][contains(text(),'Submariner is healthy')]",
        By.XPATH,
    ),
    "dr-globalnet-enabled": (
        "//*[contains(text(),'Globalnet')]/following-sibling::*//*[contains(text(),'Enabled')]",
        By.XPATH,
    ),
    "dr-policy-name-input": (
        "//input[contains(@id,'policy-name')]",
        By.XPATH,
    ),
    "dr-replication-interval-input": (
        "//input[@type='number' and ancestor::*[contains(.,'Replication interval')]]",
        By.XPATH,
    ),
    "dr-review-cluster-pair-configured": (
        "//span[@data-test='status-text'][contains(.,'Configured')]",
        By.XPATH,
    ),
    "dr-back-btn": ("//button[.//span[text()='Back']]", By.XPATH),
    "dr-create-btn": ("//button[.//span[text()='Create']]", By.XPATH),
    "dr-cancel-btn": ("//button[.//span[text()='Cancel']]", By.XPATH),
    "dr-pairing-in-progress": (
        "//h2[contains(text(),'Cluster pairing in progress')]",
        By.XPATH,
    ),
    "dr-clusters-paired-success": (
        "//h2[contains(text(),'Clusters paired successfully')]",
        By.XPATH,
    ),
    "dr-view-policy-btn": ("//button[.//span[text()='View policy']]", By.XPATH),
    "dr-close-btn": ("//button[.//span[text()='Close']]", By.XPATH),
    "dr-policy-row-name": (
        "//td[@data-label='name'][normalize-space(.)='{0}']",
        By.XPATH,
    ),
    "dr-policy-status-validated": (
        "//tr[.//td[@data-label='name'][normalize-space(.)='{0}']]"
        "//td[@data-label='status'][normalize-space(.)='Validated']",
        By.XPATH,
    ),
    "protected-applications-tab": (
        "//a[@data-test-id='horizontal-link-Protected applications']",
        By.XPATH,
    ),
    "protected-app-select-all-checkbox": (
        "//input[@name='bulk-select-checkbox' and @aria-label='Select all']",
        By.XPATH,
    ),
    "protected-app-selected-count": (
        "//span[@id='bulk-select-checkbox' and contains(normalize-space(.), 'selected')]",
        By.XPATH,
    ),
    "protected-app-failover-relocate-btn": (
        "//button[normalize-space()='Failover/Relocate']",
        By.XPATH,
    ),
    "batch-failover-relocate-modal": (
        "//div[@role='dialog'][.//*[contains(normalize-space(.), "
        "'Failover or relocate selected applications')]]",
        By.XPATH,
    ),
    "batch-failover-option": (
        "//div[@role='dialog']//label[@for='selectable-action-failover']",
        By.XPATH,
    ),
    "batch-relocate-option": (
        "//div[@role='dialog']//label[@for='selectable-action-relocate']",
        By.XPATH,
    ),
    "batch-action-initiate-btn": (
        "button[data-test-id='modal-initiate-action']",
        By.CSS_SELECTOR,
    ),
}

add_capacity = {
    "ocs_operator": (
        'a[data-test-operator-row="OpenShift Container Storage"]',
        By.CSS_SELECTOR,
    ),
    "odf_operator": (
        'a[data-test-operator-row="OpenShift Data Foundation"]',
        By.CSS_SELECTOR,
    ),
    "storage_cluster_tab": (
        'a[data-test-id="horizontal-link-Storage Cluster"]',
        By.CSS_SELECTOR,
    ),
    "storage_system_tab": (
        'a[data-test-id="horizontal-link-Storage System"]',
        By.CSS_SELECTOR,
    ),
    "kebab_storage_cluster": ("//button[@data-test-id='kebab-button']", By.XPATH),
    "add_capacity_button": ('button[data-test-action="Add Capacity"]', By.CSS_SELECTOR),
    "storage_cluster_add_capacity": (
        "//button[@id='ADD_CAPACITY'] | //button[normalize-space()='Add Capacity']",
        By.XPATH,
    ),
    "select_sc_add_capacity": (
        'button[data-test="add-cap-sc-dropdown"]',
        By.CSS_SELECTOR,
    ),
    "thin_sc": ('a[id="thin-link"]', By.CSS_SELECTOR),
    "gp2_sc": ('a[id="gp2-link"]', By.CSS_SELECTOR),
    "gp2-csi_sc": ('a[id="gp2-csi-link"]', By.CSS_SELECTOR),
    "gp3-csi_sc": ('a[id="gp3-csi-link"]', By.CSS_SELECTOR),
    "standard_sc": ('a[id="standard-link"]', By.CSS_SELECTOR),
    "localblock_sc": ("a[id='localblock-link'], #localblock-link", By.CSS_SELECTOR),
    "managed-premium_sc": ('a[id="managed-premium-link"]', By.CSS_SELECTOR),
    "confirm_add_capacity": ('button[data-test="confirm-action"]', By.CSS_SELECTOR),
    "filter_pods": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
}

attach_storage = {
    "storage_cluster_actions": (
        '[data-test-id="details-actions"] button[data-test="kebab-button"]',
        By.CSS_SELECTOR,
    ),
    "attach_storage_button": ("ATTACH_STORAGE", By.ID),
    "device_class_input": ("device-class", By.ID),
    "type_block_btn": ("type-block", By.ID),
    "type_fs_btn": ("type-filesystem", By.ID),
    "pool_name_input": ("pool-name", By.ID),
    "select_replication_dropdown": ("replica-dropdown", By.ID),
    "replication_2": ("//button[contains(., '2-way Replication')]", By.XPATH),
    "replication_3": ("//button[contains(., '3-way Replication')]", By.XPATH),
    "new_sc_name_input": ("attach-storage-storageclass-name", By.ID),
    "confirm_action_btn": ('[data-test-id="confirm-action"]', By.CSS_SELECTOR),
    "edit_annotations_menu_item": (
        "//button[@role='menuitem' and normalize-space()='Edit annotations']",
        By.XPATH,
    ),
    "annotation_key_input": (
        'input[data-test="pairs-list-name"]',
        By.CSS_SELECTOR,
    ),
    "annotation_value_input": (
        'input[data-test="pairs-list-value"]',
        By.CSS_SELECTOR,
    ),
    "annotation_add_row_btn": (
        'button[data-test="add-button"]',
        By.CSS_SELECTOR,
    ),
    "annotation_save_btn": (
        "//button[normalize-space(.)='Save']",
        By.XPATH,
    ),
    "annotation_alert_description": (
        "//div[contains(@class, 'c-alert__description')]",
        By.XPATH,
    ),
}

add_capacity_4_11 = {
    "thin_sc": ("thin-link", By.ID),
    "gp2_sc": ("gp2-link", By.ID),
    "gp2-csi_sc": ("gp2-csi-link", By.ID),
    "gp3-csi_sc": ("gp3-csi-link", By.ID),
    "managed-csi_sc": ("managed-csi-link", By.ID),
    "standard_sc": ("standard-link", By.ID),
    "localblock_sc": ("localblock-link", By.ID),
}

add_capacity_4_12 = {
    "add_capacity_button": ("//span[text()='Add Capacity']", By.XPATH),
    "confirm_add_capacity": ('button[data-test-id="confirm-action"]', By.CSS_SELECTOR),
}

block_pool_4_12 = {
    "actions_inside_pool": (
        "//button[@data-test='storage-pool-kebab-button'] | //button[@data-test='kebab-button']",
        By.XPATH,
    ),
    "delete_pool_inside_pool": (
        "li[data-test-action='Delete Pool'] button,"
        " li[data-test-action='Delete BlockPool'] button",
        By.CSS_SELECTOR,
    ),
    "title_pool_details_page": ("//title[@data-telemetry='Details']", By.XPATH),
}
block_pool_4_13 = {
    "second_select_replica_2": ("//div[text()='2-way Replication']/..", By.XPATH),
    "pool_name": (
        "//dt[normalize-space()='Pool name']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "block_pool_volume_type": (
        "//dt[normalize-space()='Volume type']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "block_pool_replica": (
        "//dt[normalize-space()='Replicas']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "block_pool_used_capacity": (
        "//div[normalize-space()='Used']/following-sibling::div",
        By.XPATH,
    ),
    "blockpool_avail_capacity": (
        "//div[normalize-space()='Available']/following-sibling::div",
        By.XPATH,
    ),
    "blockpool_compression_status": (
        "//dt[normalize-space()='Compression status']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "blockpool_compression_eligibility": (
        "//div[normalize-space()='Compression eligibility']/following-sibling::div",
        By.XPATH,
    ),
    "blockpool_compression_ratio": (
        "//div[normalize-space()='Compression ratio']/following-sibling::div",
        By.XPATH,
    ),
    "blockpool_compression_savings": (
        "//div[normalize-space()='Compression savings']/following-sibling::div",
        By.XPATH,
    ),
    "storage_class_attached": ("//a[@data-test='inventory-sc']", By.XPATH),
}

block_pool = {
    "create_block_pool": ("yaml-create", By.ID),
    "new_pool_name": (
        'input[data-test="new-pool-name-textbox"]',
        By.CSS_SELECTOR,
    ),
    "pool_type_block": ("type-block", By.ID),
    "first_select_replica": ('button[data-test="replica-dropdown"]', By.CSS_SELECTOR),
    "second_select_replica_2": ("//button[text()='2-way Replication']", By.XPATH),
    # generated with AI Fallback
    "second_select_replica_3": (
        "//button[@role='menuitem' and .//span[text()='3-way Replication']] | //button[text()='3-way Replication']",
        By.XPATH,
    ),
    "conpression_checkbox": (
        'input[data-test="compression-checkbox"]',
        By.CSS_SELECTOR,
    ),
    "pool_confirm_create": ('button[data-test-id="confirm-action"]', By.CSS_SELECTOR),
    "actions_outside_pool": (
        'button[aria-label="Actions"], button[data-test="kebab-button"]',
        By.CSS_SELECTOR,
    ),
    "edit_labels_of_pool": (
        "//a[normalize-space()='Edit labels'] | //button[@id='Edit Labels']",
        By.XPATH,
    ),
    # generated with AI Fallback
    "edit_labels_of_pool_input": (
        "//input[@data-test='tags-input'] | //*[@id='tags-input']",
        By.XPATH,
    ),
    "invalid_label_name_note_edit_label_pool": (
        "//h4[contains(@class, 'c-alert__title')]",
        By.XPATH,
    ),
    "edit_labels_of_pool_save": ("//button[normalize-space()='Save']", By.XPATH),
    "cancel_edit_labels_of_pool": ("//button[normalize-space()='Cancel']", By.XPATH),
    "edit_pool_inside_pool": (
        'button[data-test-action="Edit BlockPool"], button[id="Edit Resource"]',
        By.CSS_SELECTOR,
    ),
    "confirm_delete_inside_pool": (
        "//button[text()='Delete'] | //button[@id='confirm-action']",
        By.XPATH,
    ),
    "replica_dropdown_edit": ('button[data-test="replica-dropdown"]', By.CSS_SELECTOR),
    "compression_checkbox_edit": (
        'input[data-test="compression-checkbox"]',
        By.CSS_SELECTOR,
    ),
    "save_pool_edit": ('button[data-test-id="confirm-action"]', By.CSS_SELECTOR),
    "pool_state_inside_pool": ('span[data-test="status-text"]', By.CSS_SELECTOR),
    "pool_cannot_be_deleted_warning": (
        "//p[@data-test='pool-bound-message']",
        By.XPATH,
    ),
    "used_raw_capacity_in_UI": ("//div[@class='ceph-raw-card-legend__text']", By.XPATH),
    "delete_pool_inside_pool": (
        "li[data-test-action='Delete Pool'] button,"
        " li[data-test-action='Delete BlockPool'] button",
        By.CSS_SELECTOR,
    ),
    "status_text_in_pool": (
        "//div[contains(@class, '-c-card__body')]//span[@data-test='status-text']",
        By.XPATH,
    ),
}

block_pool_4_22 = {
    "pool_type_filesystem": ("type-filesystem", By.ID),
    "pool_name_input": ("pool-name", By.ID),
    "policy_replication": ("policy-replication", By.ID),
    "policy_erasure_coding": ("policy-erasure-coding", By.ID),
    "ec_scheme_table_rows": (
        "//table[@aria-label='Erasure coding scheme selection']//tbody/tr",
        By.XPATH,
    ),
    "ec_scheme_radio": (
        "//tr[.//td[@data-label='Scheme (k+m)' and "
        "starts-with(normalize-space(.), '{}')]]"
        "//input[@name='radioGroup']",
        By.XPATH,
    ),
    "ec_row_scheme_cell": (
        ".//td[@data-label='Scheme (k+m)']",
        By.XPATH,
    ),
    "ec_row_overhead_cell": (
        ".//td[@data-label='Storage overhead']",
        By.XPATH,
    ),
    "ec_recommended_badge": (
        ".//span[contains(@class, 'c-badge')]",
        By.XPATH,
    ),
    "pool_replicas_in_list": (
        'span[data-test="{}-replicas"]',
        By.CSS_SELECTOR,
    ),
    "pool_replicas_all_in_list": (
        'span[data-test$="-replicas"]',
        By.CSS_SELECTOR,
    ),
    "block_pool_replica": (
        "//dt[normalize-space()='Data protection policy']"
        "/following-sibling::dd[@data-test='detail-item-value']",
        By.XPATH,
    ),
}

storageclass = {
    "create_storageclass_button": ("Create StorageClass", By.LINK_TEXT),
    "input_storageclass_name": ('input[id="storage-class-name"]', By.CSS_SELECTOR),
    "provisioner_dropdown": (
        'button[data-test="storage-class-provisioner-dropdown"]',
        By.CSS_SELECTOR,
    ),
    "pool_dropdown": ('button[id="pool-dropdown-id"]', By.CSS_SELECTOR),
    "save_storageclass": ('button[id="save-changes"]', By.CSS_SELECTOR),
    "action_inside_storageclass": (
        'button[data-test-id="actions-menu-button"]',
        By.CSS_SELECTOR,
    ),
    "delete_inside_storageclass": (
        'button[data-test-action="Delete StorageClass"], '
        'li[data-test-action="Delete StorageClass"] button',
        By.CSS_SELECTOR,
    ),
    "confirm_delete_inside_storageclass": (
        "//button[text()='Delete'] | //button[@id='confirm-action']",
        By.XPATH,
    ),
    "create-sc": (
        "#yaml-create",
        By.CSS_SELECTOR,
    ),
    "sc-name": (
        "#storage-class-name",
        By.CSS_SELECTOR,
    ),
    "sc-description": ("#storage-class-description", By.CSS_SELECTOR),
    "reclaim-policy": ("#storage-class-reclaim-policy", By.CSS_SELECTOR),
    "reclaim-policy-delete": ("//button[@id='Delete-link']", By.XPATH),
    "reclaim-policy-retain": ("#Retain-link", By.CSS_SELECTOR),
    "provisioner": ("#storage-class-provisioner", By.CSS_SELECTOR),
    "rbd-provisioner": (
        'button[id="openshift-storage.rbd.csi.ceph.com-link"]',
        By.CSS_SELECTOR,
    ),
    "cephfs-provisioner": (
        'button[id="openshift-storage.cephfs.csi.ceph.com-link"]',
        By.XPATH,
    ),
    "storage-pool": ("#pool-dropdown-id", By.CSS_SELECTOR),
    "ceph-block-pool": (
        "//div[contains(@class, 'c-dropdown__menu-item-main')]",
        By.XPATH,
    ),
    "encryption": ("#storage-class-encryption", By.CSS_SELECTOR),
    "connections-details": (
        "[class*='c-button'][class*='m-link'][data-test='edit-kms-link']",
        By.CSS_SELECTOR,
    ),
    "service-name": ("#kms-service-name", By.CSS_SELECTOR),
    "kms-address": ("#kms-address", By.CSS_SELECTOR),
    "kms-port": ("#kms-address-port", By.CSS_SELECTOR),
    "save-btn": (
        "[class*='c-button'][class*='m-secondary'][data-test='save-action']",
        By.CSS_SELECTOR,
    ),
    "advanced-settings": (
        "[class*='c-button'][class*='m-link'].ocs-storage-class-encryption__form-body",
        By.CSS_SELECTOR,
    ),
    "backend-path": ("#kms-service-backend-path", By.CSS_SELECTOR),
    "tls-server-name": ("#kms-service-tls", By.CSS_SELECTOR),
    "vault-enterprise-namespace": ("//input[@id='kms-service-namespace']", By.XPATH),
    "browse-ca-certificate": ("(//input[@type='file'])[1]", By.XPATH),
    "browse-client-certificate": ("(//input[@type='file'])[2]", By.XPATH),
    "browse-client-private-key": ("(//input[@type='file'])[3]", By.XPATH),
    "pvc-expansion-check": (
        "input[class='create-storage-class-form__checkbox']",
        By.CSS_SELECTOR,
    ),
    "save-advanced-settings": ("#confirm-action", By.CSS_SELECTOR),
    "save-service-details": (
        "[class*='c-button'][class*='m-secondary'][data-test='save-action']",
        By.CSS_SELECTOR,
    ),
    "create": ("#save-changes", By.CSS_SELECTOR),
    "sc-dropdown": ("button[data-test-id='dropdown-button']", By.CSS_SELECTOR),
    "name-from-dropdown": ("//button[@id='NAME-link']", By.XPATH),
    "sc-search": ("input[placeholder='Search by name...']", By.CSS_SELECTOR),
    "select-sc": ("//a[normalize-space()='{}']", By.XPATH),
    "sc-actions": ("button[aria-label='Actions']", By.CSS_SELECTOR),
    "delete-storage-class": (
        "button[data-test-action='Delete StorageClass'], "
        ""
        "li[data-test-action='Delete StorageClass'] button",
        By.CSS_SELECTOR,
    ),
    "approve-storage-class-deletion": ("#confirm-action", By.CSS_SELECTOR),
    "backing_store_type": (
        "//*[text()='{}']/preceding-sibling::input[@name='backing-storage-radio-group']",
        By.XPATH,
    ),
    "button_with_txt": ("//button[text()=('{}')]", By.XPATH),
    "volume_binding_mode": (
        "button[id='storage-class-volume-binding-mode']",
        By.CSS_SELECTOR,
    ),
    "immediate_binding_mode": ("button[id='Immediate-link']", By.CSS_SELECTOR),
}

storageclass_4_9 = {
    "volume_binding_mode": (
        "#storage-class-volume-binding-mode",
        By.CSS_SELECTOR,
    ),
    "wait_for_first_consumer": (
        "#WaitForFirstConsumer-link",
        By.CSS_SELECTOR,
    ),
    "immediate": ("#Immediate-link", By.CSS_SELECTOR),
    "new_kms": ("#create-new-kms-connection", By.CSS_SELECTOR),
    "toggle_switch": ("no-label-switch-on-on", By.ID),
}

validation = {
    "object_service_button": ("//button[text()='Object Service']", By.XPATH),
    "data_resiliency_button": ("//button[text()='Data Resiliency']", By.XPATH),
    "search_ocs_installed": ('input[data-test-id="item-filter"]', By.CSS_SELECTOR),
    "ocs_operator_installed": (
        'a[data-test-operator-row="OpenShift Container Storage"]',
        By.CSS_SELECTOR,
    ),
    "osc_subscription_tab": (
        'a[data-test-id="horizontal-link-olm~Subscription"]',
        By.CSS_SELECTOR,
    ),
    "osc_all_instances_tab": (
        'a[data-test-id="horizontal-link-olm~All instances"]',
        By.CSS_SELECTOR,
    ),
    "osc_storage_cluster_tab": (
        'a[data-test-id="horizontal-link-Storage Cluster"]',
        By.CSS_SELECTOR,
    ),
    "osc_backing_store_tab": (
        'a[data-test-id="horizontal-link-Backing Store"], button[data-test="horizontal-link-Backing Store"]',
        By.CSS_SELECTOR,
    ),
    "osc_bucket_class_tab": (
        'a[data-test-id="horizontal-link-Bucket Class"], button[data-test="horizontal-link-Bucket Class"]',
        By.CSS_SELECTOR,
    ),
    "namespacestore_page": (
        'a[data-test-id="horizontal-link-Namespace Store"], button[data-test="horizontal-link-Namespace Store"]',
        By.CSS_SELECTOR,
    ),
    "capacity_breakdown_options": (
        'button[class*="c-select__toggle"]',
        By.CSS_SELECTOR,
    ),
    "capacity_breakdown_projects": ("//button[text()='Projects']", By.XPATH),
    "capacity_breakdown_pods": ("//button[text()='Pods']", By.XPATH),
    "storage_cluster_readiness": ("//*[contains(text(),'Ready')]", By.XPATH),
    "backingstore_name": ("input[placeholder='my-backingstore']", By.CSS_SELECTOR),
    "namespacestore_name": ("input[placeholder='my-namespacestore']", By.CSS_SELECTOR),
    "blockpool_name": (
        "input[placeholder='my-block-pool'], input[id=pool-name]",
        By.CSS_SELECTOR,
    ),
    "input_value_validator_icon": (
        "//button[@aria-label='Validation']",
        By.XPATH,
    ),
    "input_validation_popup_container": (
        By.XPATH,
        "//ul[contains(@class, 'c-helper-text')]",
    ),
    "text_input_field_error_improvements": (
        "input[data-ouia-component-id='OUIA-Generated-TextInputBase-1']",
        By.CSS_SELECTOR,
    ),
    "blockpool_status": ("//span[@data-test='status-text']", By.XPATH),
    "capacity_breakdown_cards": (
        "//*[@class='capacity-breakdown-card__legend-link']",
        By.XPATH,
    ),
    "capacity_breakdown_card": (
        "(//*[@class='capacity-breakdown-card__legend-link'])[{}]",
        By.XPATH,
    ),
    # get size in such format: 'ocs-stora...2.06 GiB'
    "capacity_breakdown_card_size": (
        "((//*[@class='capacity-breakdown-card__legend-link'])[{}]/child::*)[1]",
        By.XPATH,
    ),
    "req_capacity_dropdown_selected": (
        "//div[@id='breakdown-card-title']/following-sibling::*//*[contains(@class, 'c-select__toggle-text')] | "
        "//div[contains(@class, 'c-select ceph-capacity-breakdown-card-header__dropdown')]"
        "//*[contains(@class, 'c-select__toggle-text')]",
        By.XPATH,
    ),
    "req_capacity_dropdown_btn_one": (
        "//div[contains(@class, 'select') and contains(@class, 'ceph-capacity-breakdown-card-header__dropdown')]",
        By.XPATH,
    ),
    "req_capacity_dropdown_btn_two": (
        "(//span[contains(@class, 'c-select__toggle-arrow')])[2]",
        By.XPATH,
    ),
    "req_capacity_dropdown_list_option": (
        "//button[contains(@class, 'c-select__menu-item') and contains(text(), '{}')]",
        By.XPATH,
    ),
    "req_capacity_dropdown_namespace": (
        "//button[@data-test='odf-capacity-breakdown-card-pvc-namespace-dropdown']",
        By.XPATH,
    ),
    "req_capacity_dropdown_namespace_input": ("search-bar", By.ID),
    "req_capacity_dropdown_namespace_input_select": ("//li[@id='{}-link']", By.XPATH),
    "developer_dropdown": (
        'button[data-test-id="perspective-switcher-toggle"]',
        By.CSS_SELECTOR,
    ),
    "select_administrator": (
        "//h2[@data-test-id='perspective-switcher-menu-option' and normalize-space()='Administrator']/ancestor"
        "::button[@role='option'] | //h2[.='Administrator']/ancestor::button[contains(@class, 'c-menu__item')]",
        By.XPATH,
    ),
    "storage-pools-tab": (
        "button[data-test='horizontal-link-Storage pools']",
        By.CSS_SELECTOR,
    ),
    "block-and-file-tab-active": (
        "button[data-test='horizontal-link-Block and File'][aria-selected='true']",
        By.CSS_SELECTOR,
    ),
    "object-tab": (
        "button[data-test='horizontal-link-Object']",
        By.CSS_SELECTOR,
    ),
    "block-and-file-tab": (
        "button[data-test='horizontal-link-Block and File']",
        By.CSS_SELECTOR,
    ),
    "storage_cluster_title": ('[data-test-id="resource-title"]', By.CSS_SELECTOR),
}

validation_4_7 = {
    "object_service_tab": (
        'a[data-test-id="horizontal-link-Object Service"]',
        By.CSS_SELECTOR,
    ),
    "persistent_storage_tab": (
        'a[data-test-id="horizontal-link-Persistent Storage"]',
        By.CSS_SELECTOR,
    ),
}

validation_4_8 = {
    "object_service_tab": (
        'a[data-test-id="horizontal-link-Object"]',
        By.CSS_SELECTOR,
    ),
    "persistent_storage_tab": (
        'a[data-test-id="horizontal-link-Block and File"]',
        By.CSS_SELECTOR,
    ),
    "ocs-operator": ("//h1[normalize-space()='OpenShift Container Storage']", By.XPATH),
}

validation_4_9 = {
    "storage_systems": (
        "//a[@data-test-id='horizontal-link-Storage Systems'] | //a[text()='Storage cluster'] ",
        By.XPATH,
    ),
    "ocs-storagecluster-storagesystem-status": (
        "//*[text()= 'Ready']",
        By.XPATH,
    ),
    "ocs-storagecluster-storagesystem": (
        "a[href='/odf/system/ocs.openshift.io~v1~storagecluster/ocs-storagecluster/overview']"
        "a[href='/odf/system/ns/openshift-storage/ocs.openshift.io~v1~storagecluster/ocs-storagecluster/overview']",
        By.CSS_SELECTOR,
    ),
    "ocs-external-storagecluster-storagesystem": (
        "a[href='/odf/system/ocs.openshift.io~v1~storagecluster/ocs-external-storagecluster/overview']",
        By.CSS_SELECTOR,
    ),
    "odf-overview": ("a[data-test-id='horizontal-link-Overview']", By.CSS_SELECTOR),
    "1_storage_system": ("//button[normalize-space()='1 Storage System']", By.XPATH),
    "blockandfile": (
        "a[data-test-id='horizontal-link-Block and File']",
        By.CSS_SELECTOR,
    ),
    "object": ("a[data-test-id='horizontal-link-Object']", By.CSS_SELECTOR),
    "blockpools": ("a[data-test-id='horizontal-link-BlockPools']", By.CSS_SELECTOR),
    "ocs-storagecluster-cephblockpool-status": (
        "//a[text()='ocs-storagecluster-cephblockpool']/../following-sibling::*//span[@data-test='status-text']",
        By.XPATH,
    ),
    "ocs-storagecluster-cephfilesystem-data0-status": (
        "//td[text()='ocs-storagecluster-cephfilesystem-data0']/..//*[@data-test='status-text']",
        By.XPATH,
    ),
    "ocs-storagecluster-cephblockpool": (
        ".co-resource-item__resource-name[data-test='ocs-storagecluster-cephblockpool']",
        By.CSS_SELECTOR,
    ),
    "odf-health-icon-color": (
        "//*[@data-test='OpenShift Data Foundation-health-item-icon']//*[@aria-labelledby='icon-title-403']",
        By.XPATH,
    ),
    "odf-capacityCardLink": ("//a[@class='odf-capacityCardLink--ellipsis']", By.XPATH),
    "storagesystem-details-page": (
        "//li[normalize-space()='StorageSystem details']",
        By.XPATH,
    ),
    "odf-performanceCardLink": (
        "td[class*='performanceCard--verticalAlign'] a",
        By.CSS_SELECTOR,
    ),
    "storagesystems": (
        "[class*='c-breadcrumb__link']",
        By.CSS_SELECTOR,
    ),
    "console_plugin_option": (
        "//button[contains(@class, 'button') and contains(@class, 'm-link') and contains(@class, 'm-inline') and "
        "@data-test='edit-console-plugin'] | //button[@data-test='edit-console-plugin']",
        By.XPATH,
    ),
    "save_console_plugin_settings": ("#confirm-action", By.CSS_SELECTOR),
    "warning-alert": (
        "//div[contains(@class,'c-alert') and contains(@class,'-m-warning')]",
        By.XPATH,
    ),
    "refresh-web-console": (
        "//button[normalize-space()='Refresh web console']",
        By.XPATH,
    ),
    "odf-operator": (
        "//h1[normalize-space()='OpenShift Data Foundation']",
        By.XPATH,
    ),
    "odf-operator-by-display-name": ("//h1[normalize-space()='{}']", By.XPATH),
    # project-dropdown is different for Storage pages and generic such as Operators/Installed Operators
    "project-dropdown": (
        "//span[contains(@class, 'menu-toggle__text') and contains(text(), 'Project:')] | "
        "//div[@class='co-namespace-dropdown']",
        By.XPATH,
    ),
    "project-search-bar": ("input[placeholder='Select project...']", By.CSS_SELECTOR),
    "plugin-available": ("//*[text()='Plugin available']", By.XPATH),
    "storage-system-on-installed-operators": (
        "a[title='storagesystems.odf.openshift.io']",
        By.CSS_SELECTOR,
    ),
    # show-default-projects works both on OCP 4.14 and 4.15
    "show-default-projects": (
        "[class*='c-switch__toggle']",
        By.CSS_SELECTOR,
    ),
    "ocs-storagecluster-storgesystem": (
        ".co-resource-item__resource-name[data-test-operand-link='ocs-storagecluster-storagesystem']",
        By.CSS_SELECTOR,
    ),
    "resources-tab": ("a[data-test-id='horizontal-link-Resources']", By.CSS_SELECTOR),
    "system-capacity": ("//h2[normalize-space()='System Capacity']", By.XPATH),
    "ocs-storagecluster": ("//a[normalize-space()='ocs-storagecluster']", By.XPATH),
    "storagesystem-status-card": (
        "//button[contains(@class, 'button') and contains(@class, 'm-link') and contains(@class, 'm-inline') and "
        "contains(@class, 'co-status-card__popup')] | //button[@data-test='health-popover-link']",
        By.XPATH,
    ),
    "block-and-file-health-message": ("div[class='text-muted']", By.CSS_SELECTOR),
    "storage-system-status-card-hyperlink": (
        "//div[@class='odf-status-popup__row']//a[contains(text(),'ocs-storagecluster')] | "
        "//div[@class='odf-status-card__popup--margin']//a[contains(text(),'ocs-storagecluster')]",
        By.XPATH,
    ),
    "storage-system-external-status-card-hyperlink": (
        "//div[@role='dialog']//a[contains(text(),'ocs-external-storagecluster-storagesystem')]",
        By.XPATH,
    ),
    "storagesystem-details": (
        "//li[normalize-space()='StorageSystem details']",
        By.XPATH,
    ),
    "storagesystem-details-compress-state": (
        "#compressionStatus, "
        "span[data-test='ocs-storagecluster-cephblockpool-compression']",
        By.CSS_SELECTOR,
    ),
    "storagecluster-blockpool-details-compress-status": (
        "[data-test-id='compression-details-card'] dd[class='co-overview-details-card__item-value'], "
        "div[data-test-id='compression-details-card'] div[class*='c-description-list__text']",
        By.CSS_SELECTOR,
    ),
    "performance-card": (
        "//div[contains(@class,'c-card__title') and contains(text(), 'Performance')] | "
        "//div[contains(@class,'c-card__title-text') and contains(text(),'Performance')]",
        By.XPATH,
    ),
    "backingstore": ("//a[normalize-space()='Backing Store']", By.XPATH),
    "backingstore-link": (
        "//a[normalize-space()='noobaa-default-backing-store']",
        By.XPATH,
    ),
    "backingstore-status": ("span[data-test='status-text']", By.CSS_SELECTOR),
    "backingstorage-breadcrumb": (
        "[class*='c-breadcrumb__link'][data-test-id='breadcrumb-link-1']",
        By.CSS_SELECTOR,
    ),
    "bucketclass": ("a[data-test-id='horizontal-link-Bucket Class']", By.CSS_SELECTOR),
    "bucketclass-link": (
        "//a[normalize-space()='noobaa-default-bucket-class']",
        By.XPATH,
    ),
    "bucketclass-status": ("//span[@data-test='status-text']", By.XPATH),
    "bucketclass-breadcrumb": (
        "[class*='c-breadcrumb__link'][data-test-id='breadcrumb-link-1']",
        By.CSS_SELECTOR,
    ),
    "namespace-store": ("//a[normalize-space()='Namespace Store']", By.XPATH),
    "search-project": ("input[placeholder='Select project...']", By.CSS_SELECTOR),
}

validation_4_10 = {
    "system-capacity": ("//div[contains(text(),'System Capacity')]", By.XPATH),
    "ocs-storagecluster-storagesystem": (
        "//a[.='ocs-storagecluster-storagesystem'] | "
        "//a[contains(@href, 'odf/system')]",
        By.XPATH,
    ),
    "ocs-external-storagecluster-storagesystem": (
        "a[href='/odf/system/ocs.openshift.io~v1~storagecluster/ocs-external-storagecluster-storagesystem/overview']",
        By.CSS_SELECTOR,
    ),
    "performance-card": ("//div[contains(text(),'Performance')]", By.XPATH),
    "storagesystem-status-card": (
        "[class*='c-button'][class*='m-link'][class*='m-inline'].co-status-card__popup, "
        "button[data-test='health-popover-link']",
        By.CSS_SELECTOR,
    ),
    "storage-system-health-card-hyperlink": (
        "//div[@class='odf-storageSystemPopup__item--margin']//a[contains(text(),'ocs-storagecluster-storagesystem')]",
        By.XPATH,
    ),
}

validation_4_11 = {
    "overview_odf_4_10": ("//a[@data-test-id='horizontal-link-Overview']", By.XPATH),
    "odf-overview": ("//a[@data-test-id='horizontal-link-Overview']", By.XPATH),
    "object": ("//span[normalize-space()='Object']", By.XPATH),
    "object-odf-4-10": ("//a[normalize-space()='Object']", By.XPATH),
    "blockandfile": ("//span[normalize-space()='Block and File']", By.XPATH),
    "blockandfile-odf-4-10": ("//a[normalize-space()='Block and File']", By.XPATH),
    "blockpools": (
        "//span[normalize-space()='BlockPools'] | "
        "//button[@data-test='horizontal-link-Storage pools']",
        By.XPATH,
    ),
    "blockpools-odf-4-10": ("//a[normalize-space()='BlockPools']", By.XPATH),
    "system-capacity": ("//div[contains(text(),'System Capacity')]", By.XPATH),
    "backingstorage-breadcrumb": ("//a[normalize-space()='BackingStores']", By.XPATH),
    "backingstorage-breadcrumb-odf-4-10": (
        "//a[normalize-space()='noobaa.io~v1alpha1~BackingStore']",
        By.XPATH,
    ),
    "bucketclass-breadcrumb": ("//a[normalize-space()='BucketClasses']", By.XPATH),
    "bucketclass-breadcrumb-odf-4-10": (
        "//a[normalize-space()='noobaa.io~v1alpha1~BucketClass']",
        By.XPATH,
    ),
}

validation_4_12 = {
    "storage-system-on-installed-operators": (
        "//a[normalize-space()='Storage System']",
        By.XPATH,
    ),
}

validation_4_13 = {
    "topology_tab": ("//span[normalize-space()='Topology']", By.XPATH),
    # locator presented only if the tab is active
    "odf-overview-tab-active": (
        "//li[@class='co-m-horizontal-nav__menu-item co-m-horizontal-nav-item--active']"
        "//a[@data-test-id='horizontal-link-Overview'] | "
        "//a[@data-test-id='horizontal-link-Overview' and @aria-selected='true']",
        By.XPATH,
    ),
    "status-storage-popup-content": (
        "//div[contains(@class, 'popover') and contains(@class, 'm-top')]//*[contains(text(), 'Storage System')] | "
        "//div[contains(@class, 'popover') and contains(@class, 'm-top')]//*[contains(text(), 'Storage System')] |"
        "//div[@class='odf-status-card__popup--margin']//a[contains(text(),'ocs-storagecluster')]",
        By.XPATH,
    ),
    "namespace-store-tab-active": (
        "//button[contains(@class, 'c-tabs__link') and @aria-selected='true']"
        "//span[normalize-space()='Namespace Store'] | "
        "//button[contains(@class, 'c-tabs__link') and @aria-selected='true']"
        "//span[normalize-space()='Namespace Store']",
        By.XPATH,
    ),
}

validation_4_14 = {
    "system-capacity": ("//div[contains(text(),'System raw capacity')]", By.XPATH),
    "storagesystems_overview": (
        "//button[@data-test='horizontal-link-Overview']",
        By.XPATH,
    ),
    "storage_capacity": (
        "//div[contains(@class,'ceph-raw-card-legend__title') and text()='{}']"
        "/ancestor::div[2]//div[@class='ceph-raw-card-legend__text']",
        By.XPATH,
    ),
    "generate_client_onboarding_token_button": (
        "//button[text()='Generate client onboarding token']",
        By.XPATH,
    ),
    "copy to clipboard": ("//button[text()='Copy to clipboard']", By.XPATH),
    "onboarding_token": ("//*[@class='odf-onboarding-modal__text-area']", By.XPATH),
}

validation_4_17 = {
    "locate_average_of_storage_consumption": (
        "//div[contains(@class,'m-flex-1')][1]",
        By.XPATH,
    ),
    "locate_estimated_days_along_with_value": (
        "//div[contains(@class,'m-flex-1')][2]",
        By.XPATH,
    ),
    "select_administrator": (
        "//a[contains(@class,'m-icon') and contains(@class,'c-dropdown__menu-item')]"
        "//h2[normalize-space()='Administrator'] | "
        "//h2[.='Administrator']/ancestor::button[contains(@class, 'c-menu__item')]",
        By.XPATH,
    ),
}

_ENCRYPTION_SUMMARY_ENABLED = (
    "//dt[@data-test='detail-item-title' and normalize-space()='Encryption']"
    "/following-sibling::dd[@data-test='detail-item-value']"
    "//button[normalize-space()='Enabled' or normalize-space()='Not enabled']",
    By.XPATH,
)
_ENCRYPTION_SUMMARY_CLOSE = (
    "//div[@role='dialog']//button[@aria-label='Close']",
    By.XPATH,
)
_ENCRYPTION_SUMMARY_CONTENT = (
    "//div[@role='dialog'][.//button[@aria-label='Close']][.//h6]",
    By.XPATH,
)
# Relative xpaths from an encryption summary h6 to its status row (PF5/PF6)
_ENCRYPTION_STATUS_ROW_XPATHS = (
    "./parent::*/parent::*",
    "./ancestor::*[contains(@class, 'l-flex') and not(contains(@class, '__item'))][1]",
    "./ancestor::*[contains(@class, 'flex') and not(contains(@class, '__item'))][1]",
)

validation_4_18 = {
    "encryption_summary": {
        "file_and_block": {
            "enabled": _ENCRYPTION_SUMMARY_ENABLED,
            "close": _ENCRYPTION_SUMMARY_CLOSE,
            "encryption_content_data": _ENCRYPTION_SUMMARY_CONTENT,
        },
        "object_storage": {
            "enabled": _ENCRYPTION_SUMMARY_ENABLED,
            "close": _ENCRYPTION_SUMMARY_CLOSE,
            "encryption_content_data": _ENCRYPTION_SUMMARY_CONTENT,
        },
        "status_row_xpaths": _ENCRYPTION_STATUS_ROW_XPATHS,
    }
}
validation_4_20 = {
    "block-and-file-tab-active": (
        "//button[@data-test='horizontal-link-Block and File' and @aria-selected='true']",
        By.XPATH,
    ),
    "block-and-file-tab": (
        "//button[@data-test='horizontal-link-Block and File']",
        By.XPATH,
    ),
    "object-tab": ("//button[@data-test='horizontal-link-Object']", By.XPATH),
    "object-tab-active": (
        "//button[@data-test='horizontal-link-Object' and @aria-selected='true']",
        By.XPATH,
    ),
    "storage-pools-tab": (
        "//button[@data-test='horizontal-link-Storage pools']",
        By.XPATH,
    ),
    "topology_tab": ("//button[@data-test='horizontal-link-Topology']", By.XPATH),
    "storage-pool-storage-cluster-status-from-card": (
        "//div[@data-test='Storage Cluster-health-item-icon']"
        "//span[contains(@class,'-c-icon__content')]//*[name()='svg']",
        By.XPATH,
    ),
    # Data Resiliency
    "storage-pool-data-resiliency-status-from-card": (
        "//div[@data-test='Data Resiliency-health-item-icon']"
        "//span[contains(@class,'-c-icon__content')]//*[name()='svg']",
        By.XPATH,
    ),
    "storage-pools-breadcrumb-link": (
        "//a[normalize-space()='Storage pools']",
        By.XPATH,
    ),
    "breadcrumb-storage-pools": (
        "//a[contains(@class, '-c-breadcrumb__link') and text()='Storage pools']",
        By.XPATH,
    ),
}

validation_4_21 = {
    "breadcrumbs": (
        "//a[contains(@class, '-c-breadcrumb__link') and text()='Overview']",
        By.XPATH,
    ),
    "silenced_alerts_btn": ("//span[contains(text(), 'Silenced Alerts')]/..", By.XPATH),
    "last_24_hours_btn": ("//span[contains(text(), 'Last 24 hours')]/..", By.XPATH),
    "severity_filter": (
        "//button[contains(@class,'health-overview-filter-toolbox__check-type')]",
        By.XPATH,
    ),
    "severity": (
        "//button//span[contains(text(),'{}')]",
        By.XPATH,
    ),
    "filter_by_details": (
        "//input[@placeholder='Find by name or details'] | //input[@placeholder='Find by name']",
        By.XPATH,
    ),
    "issue_table_checkbox": (
        "//input[@id='select-all' or @name='check-all']",
        By.XPATH,
    ),
    "silence_alerts": (
        "//button[normalize-space()='Silence']",
        By.XPATH,
    ),
    "unsilence_alerts": (
        "//button[normalize-space()='Unsilence']",
        By.XPATH,
    ),
    "silence_popup": (
        "//span[contains(text(),'Silence alert')]",
        By.XPATH,
    ),
    "silence_type_indefinite_radio": (
        "//input[@id='silence-type-indefinite']",
        By.XPATH,
    ),
    "filter_indefinite_checkbox": (
        "//span[contains(@class,'c-menu__item-text')"
        " and normalize-space()='Indefinite']/ancestor::label//input[@type='checkbox']",
        By.XPATH,
    ),
    "all_checks": (
        "//button[.//span[normalize-space()='All checks']]",
        By.XPATH,
    ),
    "checks_list": (
        "//div[contains(@class,'c-menu__content')]",
        By.XPATH,
    ),
    "select_alert": (
        "//input[@name='checkrow{}']",
        By.XPATH,
    ),
    "duration_input": (
        "//input[@name='duration']",
        By.XPATH,
    ),
    "duration_increase": (
        "//button[@aria-label='Increase duration']",
        By.XPATH,
    ),
    "duration_decrease": (
        "//button[@aria-label='Decrease duration']",
        By.XPATH,
    ),
    "silence_popup_button": (
        "//footer//button[normalize-space()='Silence']",
        By.XPATH,
    ),
    "infra_health_checks": (
        "//a[contains(normalize-space(.), 'View health checks')]",
        By.XPATH,
    ),
    # web element returns overall score with text like '66%'
    "infra_health_score": (
        "//div[@class='odf-infrastructure-health-card__score']//h2",
        By.XPATH,
    ),
    # web element returns number of checks with text like '3'
    "critical_issues_count": (
        "//small[normalize-space(.)='Critical']/preceding-sibling::h4",
        By.XPATH,
    ),
    "moderate_issues_count": (
        "//small[normalize-space(.)='Moderate']/preceding-sibling::h4",
        By.XPATH,
    ),
    "minor_issues_count": (
        "//small[normalize-space(.)='Minor']/preceding-sibling::h4",
        By.XPATH,
    ),
    "issue_table_rows_locator": ("//table//tbody//tr", By.XPATH),
}

validation_4_22 = {
    "req_capacity_dropdown_selected": (
        "//div[@id='breakdown-card-title']/following-sibling::*//*[contains(@class, 'c-select__toggle-text')] | "
        "//button[contains(@class, 'ceph-capacity-breakdown-card-header__dropdown')]"
        "//span[contains(@class, 'c-menu-toggle__text')]",
        By.XPATH,
    ),
    "req_capacity_dropdown_btn_one": (
        "//button[contains(@class, 'ceph-capacity-breakdown-card-header__dropdown')] | "
        "//div[contains(@class, 'select') and contains(@class, 'ceph-capacity-breakdown-card-header__dropdown')]",
        By.XPATH,
    ),
    "req_capacity_dropdown_list_option": (
        "//button[contains(@class, 'c-select__menu-item') and contains(text(), '{0}')] | "
        "//button[contains(@class, 'c-menu__item')]"
        "[.//span[contains(@class, 'menu__item-text') and text()='{0}']]",
        By.XPATH,
    ),
    "req_capacity_dropdown_namespace_input_select": (
        "//button[@id='{0}-link'] | //li[@id='{0}-link']",
        By.XPATH,
    ),
    "cephfs_subvolume_card_title": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]",
        By.XPATH,
    ),
    "cephfs_subvolume_metric_toggle": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::button[@aria-expanded][1]",
        By.XPATH,
    ),
    "cephfs_subvolume_metric_option": (
        "//button[@role='option' and normalize-space(.)='{0}']",
        By.XPATH,
    ),
    "cephfs_subvolume_table_rows": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr",
        By.XPATH,
    ),
    "cephfs_subvolume_help_button": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::button[@aria-label='Help'"
        " and contains(@class,'odf-field-level-help')][1]",
        By.XPATH,
    ),
    "cephfs_subvolume_popover_body": (
        "//div[@role='dialog' and @aria-modal='true' and @aria-label='Help']",
        By.XPATH,
    ),
    "cephfs_subvolume_col_headers": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/thead/tr/th",
        By.XPATH,
    ),
    # {0} = active metric label, e.g. 'Total IOPS'
    "cephfs_subvolume_first_row_value": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr[1]/td[@data-label='{0}']",
        By.XPATH,
    ),
    "cephfs_subvolume_first_row_name_button": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr[1]//button[@aria-label='Show related pods']",
        By.XPATH,
    ),
    "cephfs_subvolume_name_popover": (
        "//div[@role='dialog'" " and .//header[normalize-space(.)='Related pods']]",
        By.XPATH,
    ),
    "cephfs_subvolume_related_pods_header": (
        "//div[@role='dialog'"
        " and .//header[normalize-space(.)='Related pods']]"
        "//header[normalize-space(.)='Related pods']",
        By.XPATH,
    ),
    "cephfs_subvolume_related_pods_links": (
        "//div[@role='dialog'"
        " and .//header[normalize-space(.)='Related pods']]"
        "//a[normalize-space(.) and not(normalize-space(.)='View all')]",
        By.XPATH,
    ),
    "cephfs_subvolume_view_all_link": (
        "//div[@role='dialog'"
        " and .//header[normalize-space(.)='Related pods']]"
        "//a[normalize-space(.)='View all']",
        By.XPATH,
    ),
    # {0} = namespace
    "cephfs_subvolume_row_name_button_by_namespace": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr"
        "[.//td[@data-label='Namespace']//a[normalize-space(text())='{0}']]"
        "//button[@aria-label='Show related pods']",
        By.XPATH,
    ),
    "cephfs_subvolume_row_by_namespace": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr"
        "[.//td[@data-label='Namespace']//a[normalize-space(text())='{0}']]",
        By.XPATH,
    ),
    # {0} = namespace, {1} = active metric label, e.g. 'Total IOPS'
    "cephfs_subvolume_value_by_namespace": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr"
        "[.//td[@data-label='Namespace']//a[normalize-space(text())='{0}']]"
        "/td[@data-label='{1}']",
        By.XPATH,
    ),
    # {0} = active metric label, e.g. 'Total IOPS'
    "cephfs_subvolume_all_row_values": (
        f"//div[contains(text(),'{constants.CEPHFS_SUBVOLUME_METRICS_CARD_TITLE}')]"
        "/following::table[1]/tbody/tr/td[@data-label='{0}']",
        By.XPATH,
    ),
}

validation_5_0 = {
    "volume_health_card": (
        "//div[@data-test='odf-volume-health-card']",
        By.XPATH,
    ),
    "volume_health_namespace_dropdown": (
        "//div[@data-test='odf-volume-health-card']"
        "//button[@data-test='odf-volume-health-card-namespace-dropdown']",
        By.XPATH,
    ),
    "volume_health_success_icon": (
        "[data-test='odf-volume-health-card'] svg[data-test='success-icon']",
        By.CSS_SELECTOR,
    ),
    "volume_health_no_issues_text": (
        "//div[@data-test='odf-volume-health-card']"
        "//*[contains(@class, 'empty-state__title-text')]",
        By.XPATH,
    ),
    "volume_health_view_all_pvcs_link": (
        "//div[@data-test='odf-volume-health-card']"
        "//a[contains(@href, 'persistentvolumeclaims')]",
        By.XPATH,
    ),
    "volume_health_attention_text": (
        "//div[@data-test='odf-volume-health-card']"
        "//*[contains(normalize-space(.), 'need attention')]",
        By.XPATH,
    ),
    "volume_health_table_rows": (
        "//div[@data-test='odf-volume-health-card']"
        "//table[@aria-label='Volume health table']/tbody/tr",
        By.XPATH,
    ),
    "volume_health_view_events_link": (
        "//div[@data-test='odf-volume-health-card']"
        "//table[@aria-label='Volume health table']"
        "//a[contains(@href, '{0}/events')]",
        By.XPATH,
    ),
    "volume_health_table_pvc_link": (
        ".//td//a[contains(@href, 'persistentvolumeclaims') "
        "and not(contains(@href, '/events'))]",
        By.XPATH,
    ),
    "volume_health_table_node_link": (
        ".//td//a[contains(@href, '/nodes/')]",
        By.XPATH,
    ),
    "volume_health_table_events_link": (
        ".//td//a[contains(@href, '/events')]",
        By.XPATH,
    ),
    "volume_health_table_pvc_hrefs": (
        "//div[@data-test='odf-volume-health-card']"
        "//table[@aria-label='Volume health table']"
        "//tbody/tr//td//a[contains(@href, 'persistentvolumeclaims') and not(contains(@href, '/events'))]",
        By.XPATH,
    ),
}

topology = {
    "topology_graph": ("//*[@data-kind='graph']", By.XPATH),
    "node_label": (
        "//*[contains(@class,'topology__node__label')"
        " and not(contains(@class,'topology__node__label__'))]",
        By.XPATH,
    ),
    # status is in class name of the node_status_axis one from pf-m-warning / pf-m-danger / pf-m-success
    "node_status_class_axis": (
        "//*[contains(@class,'topology__node__label')]//*[contains(text(), '{}')]"
        "/ancestor::*[contains(@class, 'topology__node ')]",
        By.XPATH,
    ),
    "select_entity": (
        "//*[contains(@class,'topology__node__label')]//*[contains(text(), '{}')]/..",
        By.XPATH,
    ),
    "entity_box_select_indicator": (
        "//*[contains(@class,'topology__node__label')]//*[contains(text(), '{}')]"
        "/ancestor::*[contains(@class, 'topology__node ')]",
        By.XPATH,
    ),
    "enter_into_entity_arrow": (
        "//*[contains(text(), '{}')]"
        "/ancestor::*[contains(@class, 'topology__node ')]"
        "//*[contains(@class,'topology__node__decorator') and @role='button' and not(@aria-label)]",
        By.XPATH,
    ),
    "cluster_state_ready": (
        "//*[contains(@class,'topology__group') and contains(@class,'odf-topology__group')]",
        By.XPATH,
    ),
    "cluster_in_danger": (
        "//*[contains(@class,'topology__group') and contains(@class,'odf-topology__group') "
        "and contains(@class,'odf-topology__group-state--error')]",
        By.XPATH,
    ),
    "node_group_name": (
        "//*[@data-kind='node' and @data-type='group' "
        "and not(@transform) "
        "and *[contains(@class, 'odf-topology__group--zone')]]",
        By.XPATH,
    ),
    "topology_node_parent": (
        "//*[contains(@class,'topology__group__label') "
        "and *[contains(@class, 'topology__node__label__badge')] "
        "and *[contains(@class, 'topology__node__label__icon')] ]",
        By.XPATH,
    ),
    "zoom_out": ("zoom-out", By.ID),
    "zoom_in": ("zoom-in", By.ID),
    "fill_to_screen": ("fit-to-screen", By.ID),
    "reset_view": ("reset-view", By.ID),
    "expand_to_full_screen": (
        "//a[normalize-space()='Expand to fullscreen']",
        By.XPATH,
    ),
    "close_sidebar": ("//button[@aria-label='Close']//*[name()='svg']", By.XPATH),
    "back_btn": ("//button[contains(@class, 'odf-topology__back-button')]", By.XPATH),
    "alerts_sidebar_tab": ("//span[normalize-space()='Alerts']", By.XPATH),
    "number_of_alerts": (
        "//span[normalize-space()='{}']/preceding-sibling::*//*[@data-test='status-text']",
        By.XPATH,
    ),
    "alert_list_expand_arrow": ("//span[normalize-space()='{} alerts']", By.XPATH),
    "alerts_sidebar_alert_title": (
        "//span[@class='co-status-card__alert-item-header']",
        By.XPATH,
    ),
    "details_sidebar_tab": ("//span[normalize-space()='Details']", By.XPATH),
    # use this locator to determine Node or Deployment details are open
    "details_sidebar_entity_header": (
        "//h2[@class='odf-section-heading']//span | //h2[class=contains(@class, 'odf-section-heading')]//span",
        By.XPATH,
    ),
    "details_sidebar_node_name": (
        "(//dt[normalize-space()='Name']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_status": ("(//span[@data-test='status-text'])[2]", By.XPATH),
    "details_sidebar_node_operating_system": (
        "(//dt[normalize-space()='Operating system']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_role": (
        "(//dt[normalize-space()='Role']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_instance_type": (
        "(//dt[normalize-space()='Instance type']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_kernel_version": (
        "(//dt[normalize-space()='Kernel version']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_zone": (
        "(//dt[normalize-space()='Zone']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_rack": (
        "(//dt[normalize-space()='Rack']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_OS_image": (
        "(//dt[normalize-space()='OS image']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_external_id": (
        "(//dt[normalize-space()='External ID']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_architecture": (
        "(//dt[normalize-space()='Architecture']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_kubelet_version": (
        "(//dt[normalize-space()='Kubelet version']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_annotations_number": (
        "(//dt[normalize-space()='Annotations']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_node_provider_ID": (
        "(//dt[normalize-space()='Provider ID']/following::dd)[1]",
        By.XPATH,
    ),
    # details_sidebar_node_addresses has multiple lines of text, every text should be taken with self.get_element_text()
    "details_sidebar_node_addresses": (
        "(//dt[normalize-space()='Node addresses']/following::dd)[1]/ul/li | "
        "(//dt[normalize-space()='Node addresses']/following::dd)[1]/div/ul/li",
        By.XPATH,
    ),
    "details_sidebar_node_created": (
        "(//dt[normalize-space()='Created']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_depl_created": (
        "(//dt[normalize-space()='Created at']/following::dd)[1]",
        By.XPATH,
    ),
    "details_sidebar_depl_name": (
        "//dd[@class='details-item__value' and @data-test-selector='details-item-value__Name']",
        By.XPATH,
    ),
    "details_sidebar_depl_namespace": (
        "//dd[@class='details-item__value' and @data-test-selector='details-item-value__Namespace']",
        By.XPATH,
    ),
    # details_sidebar_depl_labels points to a list of labels, use with get_elements(...)
    "details_sidebar_depl_labels": (
        "//div[@class='co-m-label co-m-label--expand']",
        By.XPATH,
    ),
    # details_sidebar_depl_label_all_texts points to a list of labels as a solid text
    "details_sidebar_depl_label_all_texts": (
        "//div[@class='co-m-label-list']",
        By.XPATH,
    ),
    "details_sidebar_depl_annotations": (
        "//dd[@class='details-item__value' and @data-test-selector='details-item-value__Annotations']",
        By.XPATH,
    ),
    "details_sidebar_depl_created_at": ("//span[@data-test='timestamp']", By.XPATH),
    "details_sidebar_depl_owner": (
        "//dd[@data-test-selector='details-item-value__Owner']//a[@class='co-resource-item__resource-name']",
        By.XPATH,
    ),
    "resources_sidebar_tab": ("//span[normalize-space()='Details']", By.XPATH),
    # resources_sidebar_resource_names points to a list of names, use with get_elements(...)
    "resources_sidebar_resource_names": (
        "//section[@data-ouia-component-type='PF4/TabContent']//*[@href]",
        By.XPATH,
    ),
    # memory of specific resource
    "resources_sidebar_resource_memory": (
        "//section[@data-ouia-component-type='PF4/TabContent']//*[@href and normalize-space()='{}']/ancestor::"
        "div[@class='row']//*[normalize-space()='Memory']/following-sibling::span",
        By.XPATH,
    ),
    "osd_information_sidebar_tab": (
        "//span[normalize-space()='OSD Information']",
        By.XPATH,
    ),
    "observe_sidebar_tab": ("//span[normalize-space()='Observe']", By.XPATH),
    "topology_search_bar": ("//input[@placeholder='Search...']", By.XPATH),
    "topology_search_bar_enter_arrow": ("//button[@aria-label='Search']", By.XPATH),
    "topology_search_bar_reset_search": ("//button[@aria-label='Reset']", By.XPATH),
    "node_filter_toggle_icon_from_node_filtering_bar": (
        "//*[contains(@class,'c-options-menu__toggle-icon')]/..",
        By.XPATH,
    ),
    # node_selector_node_filtering_bar accessible only from deployment level view of Topology
    "node_selector_from_node_filtering_bar": (
        "//li[@id='{}']//button[@role='menuitem']",
        By.XPATH,
    ),
    "current_node_from_node_filtering_bar": (
        "//span[contains(@class,'c-options-menu__toggle-text')]",
        By.XPATH,
    ),
}

alerting = {
    "alerts-tab-link": ("Alerts", By.LINK_TEXT),
    "silences-tab-link": ("Silences", By.LINK_TEXT),
    "alerting-rules-tab-link": ("Alerting rules", By.LINK_TEXT),
    "runbook_link": (
        "//a[contains(@href,'github.com/openshift/runbooks')]",
        By.XPATH,
    ),
    "alerting_rule_details_link": ("//a[normalize-space()='{}']", By.XPATH),
}

bucket_tab = {
    "provider_card_rgw": ("#rgw-s3", By.CSS_SELECTOR),
    "provider_radio_rgw": ("#rgwInternal", By.CSS_SELECTOR),
    "provider_card_mcg": ("#mcg-s3", By.CSS_SELECTOR),
    "create_bucket_button_obc": (
        "//div[text()='Create via Object Bucket Claim']",
        By.XPATH,
    ),
    "storage_class_dropdown": (
        "//button[@data-test='sc-dropdown']| //button[@data-test='storage-class-dropdown']",
        By.XPATH,
    ),
    "storage_class_noobaa_option": (
        "//*[@class='odf-resource-item' and contains(text(), 'openshift-storage.noobaa.io')]",
        By.XPATH,
    ),
    "obc_bucket_name_input": ("#obc-name", By.CSS_SELECTOR),
    "create_bucket_button_s3": (
        "//div[text()='Create via S3 API']",
        By.XPATH,
    ),
    "s3_bucket_name_input": (
        "[data-test='bucket-name']",
        By.CSS_SELECTOR,
    ),
    "s3_namespace_store_dropdown_toggle": (
        "[data-test='nns-dropdown-toggle']",
        By.CSS_SELECTOR,
    ),
    "s3_namespace_store_item": (
        "//button[@id='{}']",
        By.XPATH,
    ),
    "submit_button_s3": (
        "//button[@id='create-s3-bucket-btn']",
        By.XPATH,
    ),
    "submit_button_obc": (
        "button[data-test='obc-create'][type='submit']",
        By.CSS_SELECTOR,
    ),
    "first_bucket": (
        "tr:nth-of-type(1) a",
        By.CSS_SELECTOR,
    ),
    "bucket_link_by_name": (
        "//tr//a[contains(text(), '{}')]",
        By.XPATH,
    ),
    "create_folder_button": (
        "//button[normalize-space()='Create folder']",
        By.XPATH,
    ),
    "folder_name_input": (
        "#folder-name",
        By.CSS_SELECTOR,
    ),
    "submit_button_folder": (
        "//footer//button[@type='button'][contains(@class, 'm-primary')]",
        By.XPATH,
    ),
    "upload_button": (
        "//button[contains(text(), 'Upload')]",
        By.XPATH,
    ),
    "file_input": (
        "input[multiple][type='file'][webkitdirectory]",
        By.CSS_SELECTOR,
    ),
    "upload_submit": (
        "//button[text()='Upload']",
        By.XPATH,
    ),
    "uploaded_folder_name": (
        "//span[contains(text(), '{}')]",
        By.XPATH,
    ),
    "create_bucket_button": (
        "//*[@id='yaml-create']",
        By.XPATH,
    ),
    "pagination_next_button": (
        "button[class*='c-button'][class*='m-plain'][class*='u-ml-xs'] svg",
        By.CSS_SELECTOR,
    ),
    "pagination_prev_button": (
        "button[class*='c-button'][class*='m-plain'][class*='u-mr-xs'] svg",
        By.CSS_SELECTOR,
    ),
    "bucket_list_items": (
        "//a[starts-with(@href, '/odf/object-storage/buckets/')] |"
        "//a[starts-with(@href, '/odf/object-storage/noobaa/buckets/')] |"
        "//a[starts-with(@href, '/odf/object-storage/rgwInternal/buckets/')]",
        By.XPATH,
    ),
    "bucket_action_button": (
        "//button[@aria-label='Kebab toggle']",
        By.XPATH,
    ),
    "bucket_delete_option": (
        "//button[@tabindex='-1']",
        By.XPATH,
    ),
    "bucket_confirm_button": (
        "[class*='c-button'][class*='m-danger'][class*='m-progress']",
        By.CSS_SELECTOR,
    ),
    "bucket_confirm_input": (
        "form input[id]",
        By.CSS_SELECTOR,
    ),  # Input field for bucket name confirmation
    # Versioning locators
    "properties_tab": (
        "button[id*='tab-2-s3-overview'] span[class*='c-tabs__item-text']",
        By.CSS_SELECTOR,
    ),
    "versioning_toggle": (
        "[class*='c-switch__toggle']",
        By.CSS_SELECTOR,
    ),
    "versioning_checkbox_input": (
        "[class*='c-switch__input']",
        By.CSS_SELECTOR,
    ),
    "versioning_status": (
        "//div[contains(text(), 'Versioning')]/following-sibling::div//span[contains(@class, 'switch__label')]",
        By.XPATH,
    ),
    "versioning_enable_confirm_button": (
        "//div[contains(@class, 'c-modal-box')]//button[contains(@class, 'm-primary') and text()='Enable'] | "
        "//div[@role='dialog']//footer//button[normalize-space(.)='Enable']",
        By.XPATH,
    ),
    "versioning_cancel_confirm_button": (
        "//div[contains(@class, 'c-modal-box')]//button[contains(@class,  'm-link') and normalize-space(.)='Cancel']",
        By.XPATH,
    ),
    "file_input_directory": (
        "//input[@type='file'][@webkitdirectory]",
        By.XPATH,
    ),
    "first_folder_link": (
        "tbody tr:nth-child(1) td:nth-child(2) a:nth-child(1)",
        By.CSS_SELECTOR,
    ),
    "list_all_versions_toggle": (
        "//div[contains(@class, 'bucket-objects') or contains(@class, 'object-list')]"
        "//span[contains(@class, 'c-switch__toggle')] | "
        "//span[contains(text(), 'List all versions')]/..//span[contains(@class, 'c-switch__toggle')] | "
        "//label[contains(text(), 'List all versions')]//span[contains(@class, 'c-switch__toggle')]",
        By.XPATH,
    ),
    "version_latest_label": (
        "[class*='c-label__text']",
        By.CSS_SELECTOR,
    ),
    "upload_success_dismiss_button": (
        "button[class*='c-button'][class*='m-link'][class*='m-inline'][data-ouia-component-type*='Button']",
        By.CSS_SELECTOR,
    ),
    "file_name_text": (
        "//*[contains(text(), '{}')]",
        By.XPATH,
    ),
    "txt_files": (
        "//*[contains(text(), '.txt')]",
        By.XPATH,
    ),
    "version_id_cell": (
        "//td[@data-label='Version ID']",
        By.XPATH,
    ),
    "object_row_with_latest": (
        "//tr[.//span[contains(@class, 'c-label__text') and text()='Latest']]",
        By.XPATH,
    ),
    "version_id_for_latest": (
        "//tr[.//span[contains(@class, 'c-label__text') and text()='Latest']]//td[@data-label='Version ID']",
        By.XPATH,
    ),
    "version_actions_menu_for_latest": (
        "//tr[.//span[contains(@class, 'c-label__text') and text()='Latest']]"
        "//button[@aria-label='Kebab toggle']",
        By.XPATH,
    ),
    "delete_this_version_option": (
        "//*[contains(text(), 'Delete this version')]",
        By.XPATH,
    ),
    "delete_version_modal_title": (
        "//*[contains(text(), 'Delete version')]",
        By.XPATH,
    ),
    "delete_version_input": (
        "//input[contains(@placeholder, 'delete')]",
        By.XPATH,
    ),
    "delete_version_confirm_button": (
        "//button[contains(@class, 'm-danger') and contains(normalize-space(.), 'Delete object')]",
        By.XPATH,
    ),
    "delete_version_cancel_button": (
        "//button[contains(@class, 'c-button') and contains(@class, 'm-link') and normalize-space(.)='Cancel']",
        By.XPATH,
    ),
    "version_row_checkboxes": (
        "//input[@type='checkbox' and @aria-label[starts-with(., 'Select row')] and not(@name='check-all')]",
        By.XPATH,
    ),
    # Bucket policy locators
    "permissions_tab": (
        "[data-test='horizontal-link-Permissions']",
        By.CSS_SELECTOR,
    ),
    "bucket_policy_tab": (
        "//button[contains(., 'Bucket policy')]",
        By.XPATH,
    ),
    "policy_editor_start_scratch": (
        "//button[contains(normalize-space(), 'Start from scratch')] | "
        "//button//span[contains(text(),'Start from scratch or use predefined policy config')]",
        By.XPATH,
    ),
    "edit_policy_button": (
        "//button[normalize-space()='Edit bucket policy']",
        By.XPATH,
    ),
    "apply_policy_button": (
        "//button[normalize-space()='Apply policy']",
        By.XPATH,
    ),
    "update_policy_modal_button": (
        "//button[normalize-space()='Update policy']",
        By.XPATH,
    ),
    "policy_code_editor": (
        "div.view-lines",
        By.CSS_SELECTOR,
    ),
    # Generic fallback selectors for bucket policy buttons
    "apply_policy_generic_button": (
        "//button[contains(text(), 'Apply')]",
        By.XPATH,
    ),
    "update_policy_generic_button": (
        "//button[contains(text(), 'Update')]",
        By.XPATH,
    ),
    "save_policy_generic_button": (
        "//button[normalize-space()='Save changes']",
        By.XPATH,
    ),
    "delete_policy_button": (
        "//button[contains(@class, 'm-danger') and normalize-space()='Delete']",
        By.XPATH,
    ),
    "delete_policy_confirmation_modal": (
        "[role='dialog'][aria-modal='true']",
        By.CSS_SELECTOR,
    ),
    "delete_policy_confirmation_input": (
        "//div[@role='dialog' and .//button[normalize-space()='Confirm delete']]//input",
        By.XPATH,
    ),
    "delete_policy_confirm_button": (
        "//div[@role='dialog']//button[normalize-space()='Confirm delete']",
        By.XPATH,
    ),
    "delete_policy_confirm_button_enabled": (
        "//div[@role='dialog']//button[normalize-space()='Confirm delete' and not(@aria-disabled='true')]",
        By.XPATH,
    ),
    "primary_button": (
        "[class*='-c-button'][class*='pf-m-primary']",
        By.CSS_SELECTOR,
    ),
    "success_toast_selectors": [
        "[data-test='success-toast']",
        "[role='alert'][class*='success']",
        "[class*='-c-alert'][class*='success']",
        ".toast-notifications-list-pf .alert-success",
        ".co-alert--success",
    ],
    "block_public_access_tab": (
        "//button[contains(., 'Block public access')]",
        By.XPATH,
    ),
    "manage_public_access_settings_button": (
        "//button[normalize-space()='Manage public access settings']",
        By.XPATH,
    ),
    "refresh_bucket_button": (
        "//button[normalize-space()='Refresh']",
        By.XPATH,
    ),
    "block_all_public_access_checkbox": (
        "//label[contains(., 'Block all public access')]//input[@type='checkbox']",
        By.XPATH,
    ),
    "block_all_public_access_msg": (
        "//label[.//p[contains(., 'Block all public access')]]//span[contains(@class,'c-label__text')]",
        By.XPATH,
    ),
    "block_new_public_policies_checkbox": (
        "//label[.//p[contains(., 'granted through new public bucket policies')]]//input[@type='checkbox']",
        By.XPATH,
    ),
    "block_new_public_policies_msg": (
        "//label[.//p[contains(., 'new public bucket policies')]]//span[contains(@class,'c-label__text')]",
        By.XPATH,
    ),
    "block_cross_account_checkbox": (
        "//label[.//p[contains(., 'cross-account access')]]//input[@type='checkbox']",
        By.XPATH,
    ),
    "block_cross_account_msg": (
        "//label[.//p[contains(., 'cross-account access')]]//span[contains(@class,'c-label__text')]",
        By.XPATH,
    ),
    "save_public_access_settings_button": (
        "//button[normalize-space()='Save changes']",
        By.XPATH,
    ),
    "proceed_to_disable_public_access_button": (
        "//button[normalize-space()='Proceed to disable']",
        By.XPATH,
    ),
    # Lifecycle policy locators
    "management_tab": (
        "//*[@data-test='horizontal-link-Management'] | "
        "//span[contains(@class, 'c-tabs__item-text') and text()='Management']/parent::*",
        By.XPATH,
    ),
    "create_lifecycle_rule_button": (
        "//button[@data-test='create-button'] | "
        "//button[contains(normalize-space(),'Create lifecycle rule')]",
        By.XPATH,
    ),
    "lifecycle_rules_list": (
        '[aria-label="Lifecycle rules list page"] tbody tr',
        By.CSS_SELECTOR,
    ),
    "rule_name_by_text": (
        "//td[@data-label='Name' and text()='{}']",
        By.XPATH,
    ),
    "rule_kebab_menu": (
        "//tr[contains(., '{}')]//button[contains(@data-ouia-component-type, 'MenuToggle')]",
        By.XPATH,
    ),
    "edit_rule_option": (
        "//span[contains(@class, 'c-menu__item-text') and text()='Edit lifecycle rule']",
        By.XPATH,
    ),
    "delete_rule_option": (
        "//span[contains(@class, 'c-menu__item-text') and text()='Delete rule']",
        By.XPATH,
    ),
    # Create lifecycle rule form locators
    "rule_name_input": (
        "//input[@placeholder='Enter a valid rule name']",
        By.XPATH,
    ),
    "rule_scope_targeted": (
        "//input[@id='scope-TARGETED']",
        By.XPATH,
    ),
    "rule_scope_global": (
        "//input[@id='scope-GLOBAL']",
        By.XPATH,
    ),
    # Targeted rule locators
    "prefix_input": (
        "#prefix",
        By.CSS_SELECTOR,
    ),
    "min_object_size_checkbox": (
        "#min-object-size",
        By.CSS_SELECTOR,
    ),
    "min_object_size_input": (
        "//input[@id='min-object-size']/ancestor::div[contains(@class, 'c-form__group-body')]//input[@type='number']",
        By.XPATH,
    ),
    "max_object_size_checkbox": (
        "#max-object-size",
        By.CSS_SELECTOR,
    ),
    "max_object_size_input": (
        "//input[@id='max-object-size']/ancestor::div[contains(@class, 'c-form__group-body')]//input[@type='number']",
        By.XPATH,
    ),
    "lifecycle_actions_section": (
        "//div[contains(@class, 'c-form__section') and .//h3[text()='Lifecycle rule actions']]",
        By.XPATH,
    ),
    "incomplete_multipart_checkbox": (
        "//button[@id='INCOMPLETE_UPLOADS']",
        By.XPATH,
    ),
    "incomplete_multipart_enable_checkbox": (
        "//input[@id='incomplete-multiparts-delete']",
        By.XPATH,
    ),
    "incomplete_multipart_days_input": (
        "//input[@id='incomplete-multiparts-delete-days']",
        By.XPATH,
    ),
    "lifecycle_actions_step": (
        "//nav//button[normalize-space(.)='Lifecycle rule actions']",
        By.XPATH,
    ),
    "lifecycle_review_step": (
        "//nav//button[normalize-space(.)='Review']",
        By.XPATH,
    ),
    "wizard_next_button": (
        "//button[normalize-space()='Next']",
        By.XPATH,
    ),
    "lifecycle_create_button": (
        "//button[normalize-space()='Create'] | "
        "//button[contains(normalize-space(),'Create') and contains(@class, 'pf-m-primary')]",
        By.XPATH,
    ),
    "lifecycle_save_button": (
        "//button[normalize-space()='Save'] | "
        "//button[contains(normalize-space(),'Save') and contains(@class, 'pf-m-primary')]",
        By.XPATH,
    ),
    "lifecycle_cancel_button": (
        "//button[contains(normalize-space(),'Cancel')]",
        By.XPATH,
    ),
    # Current objects (Expiration) section
    "current_objects_accordion": (
        "//button[@id='CURRENT_OBJECTS']",
        By.XPATH,
    ),
    "expiration_delete_checkbox": (
        "#current-object-delete",
        By.CSS_SELECTOR,
    ),
    "expiration_days_input": (
        "#current-object-delete-days",
        By.CSS_SELECTOR,
    ),
    # Noncurrent objects section
    "noncurrent_objects_accordion": (
        "//button[@id='NONCURRENT_OBJECTS']",
        By.XPATH,
    ),
    "noncurrent_delete_checkbox": (
        "#noncurrent-object-delete",
        By.CSS_SELECTOR,
    ),
    "noncurrent_days_input": (
        "#noncurrent-object-delete-days",
        By.CSS_SELECTOR,
    ),
    "noncurrent_versions_input": (
        "//input[@aria-label='Input'][@type='number']",
        By.XPATH,
    ),
    # Expired markers accordion button
    "expired_markers_accordion": (
        "button[id='EXPIRED_MARKERS']",
        By.CSS_SELECTOR,
    ),
    "expired_markers_checkbox": (
        "#expired-delete-marker",
        By.CSS_SELECTOR,
    ),
    "s3_login_project_dropdown": (
        "//span[text()='Secret namespace']/ancestor::div[contains(@class, 'form__group')]"
        "//div[contains(@class, 'odf-s3-secret__dropdown')]//button",
        By.XPATH,
    ),
    "s3_login_secret_dropdown": (
        "//span[text()='Secret name']/ancestor::div[contains(@class, 'form__group')]"
        "//div[contains(@class, 'odf-s3-secret__dropdown')]//button",
        By.XPATH,
    ),
    "s3_login_dropdown_search": (
        "search-bar",
        By.ID,
    ),
    "s3_login_dropdown_item": (
        "//span[@class='odf-resource-item' and contains(., '{}')]",
        By.XPATH,
    ),
    "s3_login_sign_in_button": (
        "//button[text()='Sign in']",
        By.XPATH,
    ),
    "s3_login_success_label": (
        "//*[contains(text(), 'Signed in with credentials')]",
        By.XPATH,
    ),
    "s3_login_selected_project": (
        "//span[text()='Secret namespace']/ancestor::div[contains(@class, 'form__group')]"
        "//span[@class='odf-resource-item']",
        By.XPATH,
    ),
    "s3_login_selected_secret": (
        "//span[text()='Secret name']/ancestor::div[contains(@class, 'form__group')]//span[@class='odf-resource-item']",
        By.XPATH,
    ),
    # Object row actions (object browser)
    "object_row_kebab": (
        "//tr[.//td[@data-label='Name' and contains(normalize-space(),'{}')]]"
        "//button[@aria-label='Kebab toggle']",
        By.XPATH,
    ),
    "object_lock_enable_toggle": (
        "//label[@for='object-lock-switch']//span[contains(@class, 'c-switch__toggle')]",
        By.XPATH,
    ),
    "object_lock_status_label": (
        "#object-lock-switch-label",
        By.CSS_SELECTOR,
    ),
    "object_lock_enable_confirm_button": (
        "//div[@role='dialog']//button[contains(@class, 'm-primary')][normalize-space(.)='Enable']",
        By.XPATH,
    ),
    "default_retention_toggle": (
        "//label[@for='default-retention-switch']//span[contains(@class, 'c-switch__toggle')]",
        By.XPATH,
    ),
    "default_retention_mode_tile": (
        "//div[@role='dialog']//div[@role='option']"
        "[.//div[contains(@class, 'c-tile__title') and normalize-space(.)='{}']]",
        By.XPATH,
    ),
    "default_retention_period_input": (
        "//div[@role='dialog']//input[@aria-label='Retention period']",
        By.XPATH,
    ),
    "default_retention_unit_dropdown": (
        "//div[@role='dialog']//button[@aria-label='Typeahead single select']",
        By.XPATH,
    ),
    "default_retention_unit_option": (
        "//ul[@role='listbox']//button[@role='option'][.//span[normalize-space(.)='{}']]",
        By.XPATH,
    ),
    "default_retention_save_button": (
        "//div[@role='dialog']//button[contains(@class, 'm-primary')][normalize-space(.)='Set']",
        By.XPATH,
    ),
    "default_retention_edit_button": (
        "//div[.//label[@for='default-retention-switch']]/following-sibling::div//button[normalize-space(.)='Edit']",
        By.XPATH,
    ),
    "object_kebab_set_retention_option": (
        "//button[@role='menuitem'][.//span[normalize-space(.)='Set Retention']]",
        By.XPATH,
    ),
    "set_retention_modal_title": (
        "//div[@role='dialog']//h1[normalize-space(.)='Set retention']",
        By.XPATH,
    ),
    "modal_close_button": (
        "//div[contains(@class, 'c-modal-box__close')]//button[@aria-label='Close']",
        By.XPATH,
    ),
    "object_kebab_legal_hold_option": (
        "//button[@role='menuitem'][.//span[normalize-space(.)='Legal hold']]",
        By.XPATH,
    ),
    "legal_hold_apply_button": (
        "//*[contains(@class, 'c-alert-group__item')]"
        "//button[contains(@class, 'm-primary')][normalize-space(.)='Apply']",
        By.XPATH,
    ),
    "legal_hold_remove_button": (
        "//*[contains(@class, 'c-alert-group__item')]"
        "//button[contains(@class, 'm-primary')][normalize-space(.)='Remove']",
        By.XPATH,
    ),
    "object_action_preview": (
        "//button[normalize-space()='Preview']",
        By.XPATH,
    ),
    "folder_link_by_name": (
        "//td[@data-label='Name']//a[contains(., '{}')]",
        By.XPATH,
    ),
    "refresh_objects_button": (
        "//button[.//span[text()='Refresh']]",
        By.XPATH,
    ),
}
s3_vector_tab = {
    # S3 Vector sub-tab within Buckets page
    "s3_vector_tab_button": (
        "//button[normalize-space()='S3 Vector']",
        By.XPATH,
    ),
    # Vector bucket list
    "vector_bucket_list_items": (
        "//td[@data-label='Name']//a",
        By.XPATH,
    ),
    "vector_bucket_link_by_name": (
        "//td[@data-label='Name']//a[normalize-space()='{}']",
        By.XPATH,
    ),
    # OBC creation for vector bucket - bucket class selection
    "obc_bucketclass_dropdown": (
        "//button[@data-test='bc-dropdown']",
        By.XPATH,
    ),
    "obc_bucketclass_input": (
        'input[id="search-bar"]',
        By.CSS_SELECTOR,
    ),
    "create_vector_index_button": (
        "//button[normalize-space()='Create vector index']",
        By.XPATH,
    ),
    "index_name_input": (
        "//input[@data-test='vector-index-name']",
        By.XPATH,
    ),
    "dimension_input": (
        "//div[@id='vector-index-dimension-input']//input[@type='number']",
        By.XPATH,
    ),
    "distance_metric_cosine": (
        "//input[@id='distance-metric-cosine']",
        By.XPATH,
    ),
    "distance_metric_euclidean": (
        "//input[@id='distance-metric-euclidean']",
        By.XPATH,
    ),
    "data_type_float32": (
        "//input[@data-test='data-type-float32']",
        By.XPATH,
    ),
    "create_index_submit_button": (
        "//button[@data-test='create-vector-index']",
        By.XPATH,
    ),
    # Index list on bucket detail page.
    "index_list_items": (
        "//td[@data-label='Name']//a",
        By.XPATH,
    ),
    "index_link_by_name": (
        "//td[@data-label='Name']//a[normalize-space()='{}']",
        By.XPATH,
    ),
    # Index detail page - info fields.
    "index_detail_name": (
        "//dt[normalize-space()='Name']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "index_detail_dimension": (
        "//dt[normalize-space()='Dimension']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "index_detail_data_type": (
        "//dt[normalize-space()='DataType']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "index_detail_distance_metric": (
        "//dt[normalize-space()='Distance metric']/following-sibling::dd[1]",
        By.XPATH,
    ),
    "index_detail_vector_bucket": (
        "//a[@data-test-id='breadcrumb-link-1']",
        By.XPATH,
    ),
    "obc_bucketclass_item": (
        "//button[@id='{}-link']",
        By.XPATH,
    ),
    "row_kebab_by_name": (
        "//tr[.//a[normalize-space()='{}']]//button[@aria-label='Kebab toggle']",
        By.XPATH,
    ),
    # Delete index via row kebab on the bucket detail page
    "delete_index_option": (
        "//button[normalize-space()='Delete index']",
        By.XPATH,
    ),
    "delete_index_name_input": (
        "//input[@aria-label='Index name input']",
        By.XPATH,
    ),
    "delete_index_confirm_button": (
        "//div[@role='dialog']//button[.//span[text()='Delete index']]",
        By.XPATH,
    ),
    # Delete vector bucket from the S3 Vector tab bucket list
    "delete_vector_bucket_option": (
        "//button[normalize-space()='Delete bucket']",
        By.XPATH,
    ),
    "delete_vector_bucket_name_input": (
        "//input[@aria-label='Bucket name input']",
        By.XPATH,
    ),
    "delete_vector_bucket_confirm_button": (
        "//div[@role='dialog']//button[.//span[text()='Delete bucket']]",
        By.XPATH,
    ),
}
locate_aws_regions = {
    "region_table": ('//*[@id="main-col-body"]/div[4]/div/table', By.XPATH)
}
locate_noobaa_regions = {"regions_list": '//*[@id="read-only-cursor-text-area"]'}
data_foundation_overview = {
    "view_storage_link": ("//a[contains(normalize-space(.),'View storage')]", By.XPATH),
    "view_buckets_link": ("//a[contains(normalize-space(.),'View buckets')]", By.XPATH),
    "used_capacity_legend": (
        "//*[name()='text' and @id='legend-labels-0']//*[name()='tspan' and contains(text(), 'Used:')]",
        By.XPATH,
    ),
    "available_capacity_legend": (
        "//*[name()='text' and @id='legend-labels-1']//*[name()='tspan' and contains(text(), 'Available:')]",
        By.XPATH,
    ),
    "external_storage_systems_link": (
        "//button[normalize-space()='View external systems']",
        By.XPATH,
    ),
}

# VirtualMachine Page Locators
virtualmachine = {
    # Navigation — Virtualization section button in left nav (expand/collapse)
    "virtualization_menu": (
        "//button[text()='Virtualization']",
        By.XPATH,
    ),
    # VirtualMachines link inside expanded Virtualization section
    "virtualmachines_tab": (
        "VirtualMachines",
        By.LINK_TEXT,
    ),
    # Left nav — Workloads section button (expand/collapse)
    "workloads_menu": (
        "//button[text()='Workloads']",
        By.XPATH,
    ),
    "workloads_pods_option": (
        "Pods",
        By.LINK_TEXT,
    ),
    # Top project selector
    "project_selector_dropdown": (
        "//button[contains(@class,'co-namespace-dropdown__menu-toggle')]",
        By.XPATH,
    ),
    "project_show_default_toggle": (
        "//input[@type='checkbox'][@id[contains(.,'showDefault')]]",
        By.XPATH,
    ),
    "project_search_input": (
        "//input[@data-test='dropdown-text-filter']",
        By.XPATH,
    ),
    # Project namespace item in the dropdown — format with namespace name at runtime
    "project_namespace_item_tmpl": (
        "//button[normalize-space(.)='{namespace}']",
        By.XPATH,
    ),
    # Namespace entry in the left-side tree — format with namespace name at runtime
    "namespace_left_tree_item_tmpl": (
        "//li[contains(.,'{namespace}')]",
        By.XPATH,
    ),
    # Welcome / overlay modal close button
    "modal_close_button": (
        "//button[@aria-label='Close'][ancestor::*[@role='dialog' or contains(@class,'modal')]]",
        By.XPATH,
    ),
    # Creation wizard — top-right Create button (main action, not the dropdown arrow)
    "create_vm_button": (
        "//button[@aria-label='Create VirtualMachine']",
        By.XPATH,
    ),
    # VM name input
    "vm_name_input": (
        "//input[@id='vm-name']",
        By.XPATH,
    ),
    # Next button shared across all wizard pages
    "creation_wizard_next": (
        "//button[normalize-space(.)='Next']",
        By.XPATH,
    ),
    # Guest OS page — Other Linux card (3rd card).
    "guest_os_other_linux": (
        "//*[contains(@class,'operating-system-tile')][.//*[normalize-space(.)='Other Linux']]",
        By.XPATH,
    ),
    # Guest OS type dropdown toggle inside the preference-select-menu form group
    "guest_os_type_dropdown": (
        "//div[contains(@class,'preference-select-menu')]//button[@aria-expanded]",
        By.XPATH,
    ),
    # All centos.stream* options — button with role="option" inside the floating menu
    "guest_os_type_centos_stream_options": (
        "//button[@role='option'][.//span[@class='pf-v6-c-menu__item-text']"
        "[starts-with(normalize-space(.), 'centos.stream')]]",
        By.XPATH,
    ),
    # Compute resources — size dropdown toggle
    "compute_size_dropdown": (
        "//div[contains(@class,'instance-type-series-menu-card__size-dropdown')]//button",
        By.XPATH,
    ),
    # small: 1 CPUs, 2 GiB Memory option
    "compute_size_small_option": (
        "//button[@role='menuitem']"
        "[.//span[normalize-space(.)='small: 1 CPUs, 2 GiB Memory']]",
        By.XPATH,
    ),
    # Boot source — all centos-stream* volume rows
    "boot_volume_centos_stream_options": (
        "//td[starts-with(normalize-space(.), 'centos-stream')]",
        By.XPATH,
    ),
    # Customization — Storage tab
    "customization_storage_tab": (
        "//*[@role='tab' and normalize-space(.)='Storage']",
        By.XPATH,
    ),
    # rootdisk row three-dots kebab button
    "rootdisk_kebab_button": (
        "//button[@id='disk-actions-rootdisk']",
        By.XPATH,
    ),
    # Edit option from rootdisk kebab menu
    "rootdisk_kebab_edit": (
        "//li//button[normalize-space(.)='Edit']",
        By.XPATH,
    ),
    # StorageClass dropdown in Edit disk popup
    "edit_disk_storageclass_dropdown": (
        "//*[@data-test-id='storage-class-select']//button",
        By.XPATH,
    ),
    # StorageClass option ending with -vm
    "edit_disk_storageclass_vm_option": (
        "//button[@role='option'][contains(@id,'-vm') and "
        "substring(@id, string-length(@id)-2) = '-vm']",
        By.XPATH,
    ),
    # Resource name span inside a StorageClass dropdown option
    "sc_resource_name_span": (
        ".//span[@class='co-resource-item__resource-name']",
        By.XPATH,
    ),
    # Save button in Edit disk popup
    "edit_disk_save_button": (
        "//*[@role='dialog']//button[normalize-space(.)='Save']",
        By.XPATH,
    ),
    # Create VirtualMachine submit on Review and create page
    "create_vm_submit_button": (
        "//button[normalize-space(.)='Create VirtualMachine']",
        By.XPATH,
    ),
    # VM status field in overview description list
    "vm_status_running": (
        "//dd[@data-test-id='virtual-machine-overview-details-status']"
        "//*[normalize-space(text())='Running']",
        By.XPATH,
    ),
    "vm_status_stopped": (
        "//dd[@data-test-id='virtual-machine-overview-details-status']"
        "//*[normalize-space(text())='Stopped']",
        By.XPATH,
    ),
    # Actions menu button on VM detail page
    "actions_button": (
        "//button[normalize-space(.)='Actions']",
        By.XPATH,
    ),
    # Actions > Control submenu
    "actions_control_menu": (
        "//li//button[normalize-space(.)='Control']",
        By.XPATH,
    ),
    # Stop option inside Actions menu
    "actions_stop_option": (
        "//li//button[normalize-space(.)='Stop']",
        By.XPATH,
    ),
    # Delete option inside Actions menu
    "actions_delete_option": (
        "//li//button[normalize-space(.)='Delete']",
        By.XPATH,
    ),
    # Delete confirmation modal — Delete button
    "delete_confirm_button": (
        "//*[@role='dialog']//button[normalize-space(.)='Delete']",
        By.XPATH,
    ),
    # Delete modal — 'With grace period' checkbox
    "delete_grace_period_checkbox": (
        "//label[contains(normalize-space(.),'With grace period')]/..//input[@type='checkbox']",
        By.XPATH,
    ),
}
external_systems = {
    "connect_external_system": (
        "//button[@data-test='configure-external-systems']",
        By.XPATH,
    ),
    "connect_flash": (
        "connect-flash-system",
        By.ID,
    ),
    "connect_scale": (
        "setup-scale-storage",
        By.ID,
    ),
    "next_button": (
        "//button[contains(text(), 'Next')]",
        By.XPATH,
    ),
    # Scale-only Next button. PatternFly v6 wraps the label in a <span>, so
    # contains(text(), ...) no longer matches; normalize-space() does. Kept
    # separate from the shared next_button to avoid affecting other flows.
    "scale_next_button": (
        "//button[normalize-space()='Next']",
        By.XPATH,
    ),
    "scale_name": (
        "name",
        By.ID,
    ),
    "selected_nodes": (
        "use-selected-nodes",
        By.ID,
    ),
    "mandatory_endpoit": (
        "mandatory-endpoint-host",
        By.ID,
    ),
    "mandatory_port": (
        "mandatory-endpoint-port",
        By.ID,
    ),
    "scale_username": (
        "userName",
        By.ID,
    ),
    "scale_password": (
        "password",
        By.ID,
    ),
    "filesystem_name": (
        "fileSystemName",
        By.ID,
    ),
    "connect_scale_final": (
        "button[data-test='connect-scale-system']",
        By.CSS_SELECTOR,
    ),
    "alert_description": (
        "[class*='-c-alert__description']",
        By.CSS_SELECTOR,
    ),
    "filter": (
        "//input[@data-test='name-filter-input']",
        By.XPATH,
    ),
    "actions_button": (
        "//button[@data-test='kebab-button']",
        By.XPATH,
    ),
    "add_filesystem": (
        "ADD_REMOTE_FILE_SYSTEM",
        By.ID,
    ),
    "filesystem_name_input": (
        "input[name='remoteFileSystemName']",
        By.CSS_SELECTOR,
    ),
    "add_button": (
        "//footer//button[contains(text(), 'Add')]",
        By.XPATH,
    ),
    # Scale-only Add button (PatternFly v6 span-wrapped label); see
    # scale_next_button above. Separate from the shared add_button on purpose.
    "scale_add_button": (
        "//footer//button[normalize-space()='Add']",
        By.XPATH,
    ),
    "scale_link": (
        "//a[contains(@href, '/odf/external-systems/scale')]",
        By.XPATH,
    ),
    "filesystem_link": (
        "//td/a[contains(text(), '{}')]",
        By.XPATH,
    ),
    "delete_filesystem": (
        "Delete",
        By.ID,
    ),
    "confirm_delete": (
        "//button[@data-test='delete-action']",
        By.XPATH,
    ),
    "scale_dashboard_link": (
        "a[href*='scale.spectrum.ibm']",
        By.CSS_SELECTOR,
    ),
    "scale_operator_health": (
        "div[data-item-id='Operator-health-item'] title",
        By.CSS_SELECTOR,
    ),
    "scale_connection_health": (
        "div[data-item-id='Connection-health-item'] title",
        By.CSS_SELECTOR,
    ),
    "breadcrumb-link": (
        "a[data-test-id='breadcrumb-link-0']",
        By.CSS_SELECTOR,
    ),
    "page_title": ("span[data-test-id='resource-title']", By.CSS_SELECTOR),
    "empty_state_heading": (
        "//h4[normalize-space()='No external systems connected']",
        By.XPATH,
    ),
    "empty_state_description": (
        "//div[contains(text(), 'Start configuring your storage platform')]",
        By.XPATH,
    ),
    "connect_external_system_button": (
        "//button[normalize-space()='Connect external systems']",
        By.XPATH,
    ),
    "explore_external_systems_link": (
        "//a[normalize-space()='Explore all supported external systems']",
        By.XPATH,
    ),
    "modal_cancel_button": (
        "//button[normalize-space()='Cancel']",
        By.XPATH,
    ),
    "modal_error_alert": (
        "//div[contains(@class, 'c-alert') and contains(@class, '-m-danger')]",
        By.XPATH,
    ),
    # Single, explicit Scale connection name link (removed '|' OR operator)
    "scale_connection_name_link": (
        "//td[@data-label='Name']//a[normalize-space()='{}']",
        By.XPATH,
    ),
    "scale_local_node_count_link": (
        "a[data-test='inventory-nodes']",
        By.CSS_SELECTOR,
    ),
    "scale_node_count_edit_pencil": (
        "button[aria-label='Edit node inventory']",
        By.CSS_SELECTOR,
    ),
    "scale_encryption_edit_pencil": (
        "button[aria-label='Edit encryption']",
        By.CSS_SELECTOR,
    ),
    "add_nodes_modal_title": (
        "div[role='dialog'][class*='modal-box']",
        By.CSS_SELECTOR,
    ),
    "include_control_plane_checkbox": (
        "input#include-control-plane-nodes",
        By.CSS_SELECTOR,
    ),
    "node_row_checkbox": (
        "//tr[.//td[@data-label='Name']//a[normalize-space()='{}']]"
        "//input[@type='checkbox']",
        By.XPATH,
    ),
    "control_plane_node_name_links": (
        "//tr[.//td[@data-label='Role' and contains(normalize-space(),'control-plane')]]"
        "//td[@data-label='Name']//a",
        By.XPATH,
    ),
    "add_nodes_add_button": (
        "//div[@role='dialog']//button[normalize-space()='Add']",
        By.XPATH,
    ),
    "add_nodes_cancel_button": (
        "//div[@role='dialog']//button[normalize-space()='Cancel']",
        By.XPATH,
    ),
    "wizard_kernel_devel_verified": (
        "div[data-test='kernel-devel-status-success']",
        By.CSS_SELECTOR,
    ),
    "wizard_kernel_devel_status": (
        "div[data-test^='kernel-devel-status']",
        By.CSS_SELECTOR,
    ),
    "encryption_modal_title": (
        "//*[@role='dialog']//*[normalize-space()='Enable data encryption']",
        By.XPATH,
    ),
    "enable_encryption_checkbox": (
        "//label[contains(normalize-space(.),'Enable data encryption')]"
        "//input[@type='checkbox']",
        By.XPATH,
    ),
    "enc_username": ("//input[@id='username']", By.XPATH),
    "enc_password": ("//input[@id='password']", By.XPATH),
    "enc_port": ("//input[@id='port']", By.XPATH),
    "enc_client": ("//input[@id='client']", By.XPATH),
    "enc_remote_rkm": (
        "//input[@id='remoteRKM']",
        By.XPATH,
    ),
    "enc_ca_cert_browse": (
        "//*[@role='dialog']//input[@type='file']",
        By.XPATH,
    ),
    "enc_server_info": (
        "//input[@id='serverInformation']",
        By.XPATH,
    ),
    "enc_tenant_id": (
        "//input[@id='tenantId']",
        By.XPATH,
    ),
    "encryption_save_button": (
        "//footer//button[normalize-space()='Save']",
        By.XPATH,
    ),
    "fs_used_capacity_header": (
        "//th[normalize-space()='Used capacity']",
        By.XPATH,
    ),
    "fs_total_capacity_header": (
        "//th[normalize-space()='Total capacity']",
        By.XPATH,
    ),
    "fs_used_capacity_cell": (
        "//tr[.//*[normalize-space()='{}']]//td[@data-label='Used capacity']",
        By.XPATH,
    ),
    "fs_total_capacity_cell": (
        "//tr[.//*[normalize-space()='{}']]//td[@data-label='Total capacity']",
        By.XPATH,
    ),
    "scale_dashboard_actions_button": (
        "//div[@data-test-id='details-actions']//button[@data-test='kebab-button']",
        By.XPATH,
    ),
    "dashboard_remove_action": (
        "button#REMOVE_REMOTE_CLUSTER",
        By.CSS_SELECTOR,
    ),
    "remove_disabled_subtext": (
        "//*[contains(normalize-space(),'Cannot be removed if file systems exist')]",
        By.XPATH,
    ),
}

configure_autoscaling = {
    "capacity_scaling_menu_item": (
        "//button[@role='menuitem' and normalize-space()='Automatic capacity scaling']",
        By.XPATH,
    ),
    "autoscaling_modal": (
        "//div[@role='dialog'][.//*[normalize-space()='Automatic capacity scaling']]",
        By.XPATH,
    ),
    "autoscaling_checkbox": (
        "//input[@type='checkbox'][ancestor::*[contains(., "
        "'Enable automatic capacity scaling for your cluster')]]",
        By.XPATH,
    ),
    "expansion_limit_dropdown_button": (
        "//input[@placeholder='Select the maximum limit to which the cluster can expand.']",
        By.XPATH,
    ),
    "expansion_limit_option": (
        "//button[@role='option' and @id='select-typeahead-{}']",
        By.XPATH,
    ),
    "submit_button": (
        "//button[.//span[normalize-space()='Save changes']]",
        By.XPATH,
    ),
    "cancel_button": (
        "//button[.//span[normalize-space()='Cancel']]",
        By.XPATH,
    ),
}

configure_performance = {
    "core_storage_section": (
        "//small[@id='core-storage-desc']/parent::div",
        By.XPATH,
    ),
    "mcg_section": (
        "//small[@id='mcg-performance-desc']/parent::div",
        By.XPATH,
    ),
    "mcg_select_profile_button": (
        "//button[contains(@class, 'c-menu-toggle') and contains(@aria-label, 'Object Gateway profile')]",
        By.XPATH,
    ),
    "core_storage_select_profile_button": (
        "//button[contains(@class, 'c-menu-toggle') and contains(@aria-label, 'performance mode from the list')]",
        By.XPATH,
    ),
    "profile_menu_option": (
        "//li[contains(@class, 'c-menu__list-item')]"
        "//button[contains(translate(normalize-space(), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', "
        "'abcdefghijklmnopqrstuvwxyz'), '{}')]",
        By.XPATH,
    ),
    "save_button": (
        "//button[normalize-space()='Save']",
        By.XPATH,
    ),
    "cancel_button": (
        "//button[normalize-space()='Cancel']",
        By.XPATH,
    ),
    "node_item": (
        ".//div[contains(@class, 'node')]",
        By.XPATH,
    ),
    "node_name": (
        ".//*[contains(@class, 'node-name')]",
        By.XPATH,
    ),
    "node_selection_option": (
        ".//input[@type='checkbox']",
        By.XPATH,
    ),
}

storage_cluster_locators = {
    "configure_performance_button": (
        "//button[normalize-space()='Configure performance profiles']",
        By.XPATH,
    ),
    "kebab_storage_cluster": ("//button[@data-test='kebab-button']", By.XPATH),
}

volume_attributes_class = {
    "vac_yaml_editor": (".monaco-editor", By.CSS_SELECTOR),
    "vac_create_button": ("#save-changes", By.CSS_SELECTOR),
}

locators = {
    "5.1": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "login_client_oauth": login_client_oauth,
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14, **page_nav_4_20},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
            **deployment_4_21,
            **deployment_4_22,
        },
        "obc": {**obc, **obc_4_21},
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
            **pvc_4_21,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
            **acm_page_nav_420,
            **acm_configuration_4_20,
            **acm_configuration_4_21,
            **acm_configuration_4_22,
            **acm_configuration_5_0,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
            **validation_4_20,
            **validation_4_21,
            **validation_4_22,
            **validation_5_0,
        },
        "block_pool": {
            **block_pool,
            **block_pool_4_12,
            **block_pool_4_13,
            **block_pool_4_22,
        },
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
        "s3_vector_tab": s3_vector_tab,
        "external_systems": external_systems,
        "data_foundation_overview": data_foundation_overview,
        "attach_storage": attach_storage,
        "autoscaling": configure_autoscaling,
        "virtualmachine": virtualmachine,
        "fusion_access_storage_cluster": fusion_access_storage_cluster,
        "stretch_cluster": STRETCH_CLUSTER_LOCATORS,
        "configure_performance": configure_performance,
        "storage_cluster": storage_cluster_locators,
        "volume_attributes_class": volume_attributes_class,
    },
    "5.0": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "login_client_oauth": login_client_oauth,
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14, **page_nav_4_20},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
            **deployment_4_21,
            **deployment_4_22,
        },
        "obc": {**obc, **obc_4_21},
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
            **pvc_4_21,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
            **acm_page_nav_420,
            **acm_configuration_4_20,
            **acm_configuration_4_21,
            **acm_configuration_4_22,
            **acm_configuration_5_0,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
            **validation_4_20,
            **validation_4_21,
            **validation_4_22,
            **validation_5_0,
        },
        "block_pool": {
            **block_pool,
            **block_pool_4_12,
            **block_pool_4_13,
            **block_pool_4_22,
        },
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
        "s3_vector_tab": s3_vector_tab,
        "external_systems": external_systems,
        "data_foundation_overview": data_foundation_overview,
        "attach_storage": attach_storage,
        "autoscaling": configure_autoscaling,
        "virtualmachine": virtualmachine,
        "fusion_access_storage_cluster": fusion_access_storage_cluster,
        "stretch_cluster": STRETCH_CLUSTER_LOCATORS,
        "configure_performance": configure_performance,
        "storage_cluster": storage_cluster_locators,
        "volume_attributes_class": volume_attributes_class,
    },
    "4.22": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "login_client_oauth": login_client_oauth,
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14, **page_nav_4_20},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
            **deployment_4_21,
            **deployment_4_22,
        },
        "obc": {**obc, **obc_4_21},
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
            **pvc_4_21,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
            **acm_page_nav_420,
            **acm_configuration_4_20,
            **acm_configuration_4_21,
            **acm_configuration_4_22,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
            **validation_4_20,
            **validation_4_21,
            **validation_4_22,
        },
        "block_pool": {
            **block_pool,
            **block_pool_4_12,
            **block_pool_4_13,
            **block_pool_4_22,
        },
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
        "s3_vector_tab": s3_vector_tab,
        "external_systems": external_systems,
        "data_foundation_overview": data_foundation_overview,
        "attach_storage": attach_storage,
        "virtualmachine": virtualmachine,
        "configure_performance": configure_performance,
        "storage_cluster": storage_cluster_locators,
        "volume_attributes_class": volume_attributes_class,
    },
    "4.21": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "login_client_oauth": login_client_oauth,
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14, **page_nav_4_20},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
            **deployment_4_21,
        },
        "obc": {**obc, **obc_4_21},
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
            **pvc_4_21,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
            **acm_page_nav_420,
            **acm_configuration_4_20,
            **acm_configuration_4_21,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
            **validation_4_20,
            **validation_4_21,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
        "external_systems": external_systems,
        "data_foundation_overview": data_foundation_overview,
        "attach_storage": attach_storage,
        "volume_attributes_class": volume_attributes_class,
    },
    "4.20": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "login_client_oauth": login_client_oauth,
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14, **page_nav_4_20},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
            **acm_page_nav_420,
            **acm_configuration_4_20,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
            **validation_4_20,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
        "data_foundation_overview": data_foundation_overview,
        "external_systems": external_systems,
    },
    "4.19": {
        "login": {**login, **login_4_11, **login_4_14, **login_4_19},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": {**generic_locators, **generic_locators_4_19},
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
            **deployment_4_19,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
            **pvc_4_19,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
            **acm_page_nav_419,
            **acm_configuration_4_19,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
    },
    "4.18": {
        "login": {**login, **login_4_11, **login_4_14},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
            **acm_configuration_4_18,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
            **validation_4_18,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
        "bucket_tab": bucket_tab,
    },
    "4.17": {
        "login": {**login, **login_4_11, **login_4_14},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
            **deployment_4_17,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
            **validation_4_17,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
    },
    "4.16": {
        "login": {**login, **login_4_11, **login_4_14},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
            **deployment_4_16,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
            **acm_configuration_4_16,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "alerting": alerting,
    },
    "4.15": {
        "login": {**login, **login_4_11, **login_4_14},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
            **deployment_4_15,
        },
        "obc": obc,
        "pvc": {
            **pvc,
            **pvc_4_7,
            **pvc_4_8,
            **pvc_4_9,
            **pvc_4_12,
            **pvc_4_14,
        },
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "storage_clients": storage_clients,
        "alerting": alerting,
    },
    "4.14": {
        "login": {**login, **login_4_11, **login_4_14},
        "page": {**page_nav, **page_nav_4_10, **page_nav_4_14},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
        },
        "obc": obc,
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9, **pvc_4_12, **pvc_4_14},
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
            **acm_configuration_4_14,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
            **validation_4_13,
            **validation_4_14,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
        "mcg_stores": mcg_stores,
        "storage_clients": storage_clients,
    },
    "4.13": {
        "login": {**login, **login_4_11},
        "page": {**page_nav, **page_nav_4_10},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_13,
        },
        "obc": obc,
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9, **pvc_4_12},
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
            **acm_configuration_4_13,
        },
        "block_pool": {**block_pool, **block_pool_4_12, **block_pool_4_13},
        "storageclass": {**storageclass, **storageclass_4_9},
        "bucketclass": bucketclass,
        "topology": topology,
    },
    "4.12": {
        "login": {**login, **login_4_11},
        "page": {**page_nav, **page_nav_4_10},
        "generic": generic_locators,
        "add_capacity": {**add_capacity, **add_capacity_4_11, **add_capacity_4_12},
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
            **deployment_4_12,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
            **validation_4_12,
        },
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9, **pvc_4_10, **pvc_4_12},
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
            **acm_configuration_4_12,
        },
        "obc": obc,
        "block_pool": {**block_pool, **block_pool_4_12},
    },
    "4.11": {
        "login": {**login, **login_4_11},
        "page": {**page_nav, **page_nav_4_10},
        "generic": generic_locators,
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
            **deployment_4_11,
        },
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
            **validation_4_11,
        },
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9, **pvc_4_10},
        "acm_page": {
            **acm_page_nav,
            **acm_configuration,
            **acm_configuration_4_11,
        },
        "add_capacity": {**add_capacity, **add_capacity_4_11},
        "obc": obc,
        "block_pool": {**block_pool, **block_pool_4_12},
        "storageclass": storageclass,
    },
    "4.10": {
        "login": login,
        "page": {**page_nav, **page_nav_4_10},
        "generic": generic_locators,
        "deployment": {
            **deployment,
            **deployment_4_7,
            **deployment_4_9,
            **deployment_4_10,
        },
        "add_capacity": add_capacity,
        "validation": {
            **validation,
            **validation_4_8,
            **validation_4_9,
            **validation_4_10,
        },
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9, **pvc_4_10},
        "acm_page": {**acm_page_nav, **acm_configuration},
    },
    "4.9": {
        "login": login,
        "page": page_nav,
        "deployment": {**deployment, **deployment_4_7, **deployment_4_9},
        "generic": generic_locators,
        "validation": {**validation, **validation_4_8, **validation_4_9},
        "acm_page": {**acm_page_nav, **acm_configuration},
        "add_capacity": add_capacity,
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8, **pvc_4_9},
        "storageclass": {**storageclass, **storageclass_4_9},
    },
    "4.8": {
        "login": login,
        "page": page_nav,
        "deployment": {**deployment, **deployment_4_7},
        "generic": generic_locators,
        "ocs_operator": ocs_operator_locators,
        "obc": obc,
        "bucketclass": bucketclass,
        "mcg_stores": mcg_stores,
        "pvc": {**pvc, **pvc_4_7, **pvc_4_8},
        "validation": {**validation, **validation_4_8},
        "add_capacity": add_capacity,
        "block_pool": block_pool,
        "storageclass": storageclass,
    },
    "4.7": {
        "login": login,
        "page": page_nav,
        "deployment": {**deployment, **deployment_4_7},
        "pvc": {**pvc, **pvc_4_7},
        "add_capacity": add_capacity,
        "validation": {**validation, **validation_4_7},
    },
    "4.6": {
        "login": login,
        "page": {**page_nav, **page_nav_4_6},
        "deployment": {**deployment, **deployment_4_6},
        "pvc": {**pvc, **pvc_4_6},
        "validation": validation,
    },
}
# 4.23 uses the same locators as 5.0
locators["4.23"] = locators["5.0"]


def locators_for_current_ocp_version():
    ocp_version = get_ocp_version()
    if ocp_version in locators:
        return locators[ocp_version]
    else:
        sorted_versions = sorted(
            locators.keys(), key=lambda x: list(map(int, x.split(".")))
        )
        latest_version = sorted_versions[-1]
        logger.warning(
            f"The locators for new OCP version: {ocp_version} are not defined yet!"
            f"Locators for latest defined version of OCP: {latest_version} will be used!"
        )
        return locators[latest_version]
