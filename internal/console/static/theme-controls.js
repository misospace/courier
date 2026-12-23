/* Courier console — theme switch wiring. The preference and resolution
   algorithm lives in the vendored design/theme.js (window.msTheme); this
   file only reflects it into the nav buttons. Same-origin, no framework. */
(function () {
  "use strict";

  function sync(buttons, preference) {
    buttons.forEach(function (button) {
      button.setAttribute("aria-pressed", String(button.dataset.msTheme === preference));
    });
  }

  function wire() {
    // Without the shared controller there is nothing to reflect or set; stay inert.
    if (!window.msTheme) {
      return;
    }
    var buttons = Array.prototype.slice.call(
      document.querySelectorAll(".theme-switch button[data-ms-theme]")
    );
    if (!buttons.length) {
      return;
    }
    sync(buttons, window.msTheme.getPreference());
    buttons.forEach(function (button) {
      button.addEventListener("click", function () {
        window.msTheme.set(button.dataset.msTheme);
        sync(buttons, button.dataset.msTheme);
      });
    });
  }

  // This script sits at the end of <body>, so wire now when the buttons are parsed and defer only when they are not.
  if (document.readyState === "loading" && !document.querySelector(".theme-switch button[data-ms-theme]")) {
    document.addEventListener("DOMContentLoaded", wire);
  } else {
    wire();
  }
})();
