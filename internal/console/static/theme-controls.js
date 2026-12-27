/* Courier console — theme control wiring. The preference and resolution
   algorithm lives in the vendored design/theme.js (window.msTheme); this
   file only cycles the nav button's preference and reflects it into its
   icon and label. Same-origin, no framework. */
(function () {
  "use strict";

  // Cycle light → dark → system → light, so every stored preference is
  // reachable and system is never a dead end (Dispatch's NEXT_PREFERENCE).
  var NEXT = { light: "dark", dark: "system", system: "light" };

  function label(preference) {
    if (preference === "system") {
      return "Theme: system, currently " + window.msTheme.resolve() + ". Switch to light theme";
    }
    return "Theme: " + preference + ". Switch to " + NEXT[preference] + " theme";
  }

  function sync(button) {
    var preference = window.msTheme.getPreference();
    button.setAttribute("data-ms-icon", preference);
    var text = label(preference);
    button.setAttribute("aria-label", text);
    button.setAttribute("title", text);
  }

  function wire() {
    // Without the shared controller there is nothing to reflect or set; stay inert.
    if (!window.msTheme) {
      return;
    }
    var button = document.querySelector(".theme-toggle");
    if (!button) {
      return;
    }
    sync(button);
    button.addEventListener("click", function () {
      window.msTheme.set(NEXT[window.msTheme.getPreference()]);
      sync(button);
    });
  }

  // This script sits at the end of <body>, so wire now when the button is
  // parsed and defer only when it is not.
  if (document.readyState === "loading" && !document.querySelector(".theme-toggle")) {
    document.addEventListener("DOMContentLoaded", wire);
  } else {
    wire();
  }
})();
