import 'lucos_navbar';
import Yasgui from "@zazuko/yasgui";
import "@zazuko/yasgui/build/yasgui.min.css";

// Remove the whole figure, caption and all, if its image fails to load
const itemImage = document.querySelector(".item-image img");
if (itemImage) {
	const removeFigure = () => itemImage.closest("figure").remove();
	itemImage.addEventListener("error", removeFigure);
	// It may already have failed before this script ran
	if (itemImage.complete && itemImage.naturalWidth === 0) removeFigure();
}

const yasgui_container = document.getElementById("yasgui");
if (yasgui_container) {

	// yasgui includes any search params in requests to sparql endpoint, so ensure there are none
	if (window.location.search) {
		window.history.pushState(true, null, window.location.pathname);
	}

	const endpoint = window.location.origin+"/explore/sparql";
	const yasgui = new Yasgui(yasgui_container, {
		requestConfig: { endpoint },
		copyEndpointOnNewTab: false,
	});

	// Tabs saved in localStorage keep the endpoint they were created with
	for (const tabId of yasgui.persistentConfig.getTabs()) {
		const tab = yasgui.getTab(tabId);
		if (tab.getEndpoint() === window.location.origin+"/sparql") tab.setEndpoint(endpoint);
	}
}
