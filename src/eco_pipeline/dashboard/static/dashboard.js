/* Offline dashboard client behaviour: Mermaid rendering, Copy-to-Clipboard, confirms. */
(function () {
  "use strict";

  function initMermaid() {
    if (typeof window.mermaid === "undefined") {
      return;
    }
    if (!window.__ecoMermaidReady) {
      window.mermaid.initialize({ startOnLoad: false, securityLevel: "strict", theme: "neutral" });
      window.__ecoMermaidReady = true;
    }
    var nodes = Array.prototype.slice.call(document.querySelectorAll("pre.mermaid"));
    if (nodes.length) {
      window.mermaid.run({ nodes: nodes });
    }
  }

  function wireCopyButtons(root) {
    var buttons = (root || document).querySelectorAll("[data-copy]");
    buttons.forEach(function (button) {
      if (button.__ecoCopyWired) {
        return;
      }
      button.__ecoCopyWired = true;
      button.addEventListener("click", function () {
        var text = button.getAttribute("data-copy") || "";
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(text).then(function () {
            button.textContent = "Copied";
          });
        }
      });
    });
  }

  function wireConfirms(root) {
    var forms = (root || document).querySelectorAll("form[data-confirm]");
    forms.forEach(function (form) {
      if (form.__ecoConfirmWired) {
        return;
      }
      form.__ecoConfirmWired = true;
      form.addEventListener("submit", function (event) {
        var message = form.getAttribute("data-confirm") || "Are you sure?";
        if (!window.confirm(message)) {
          event.preventDefault();
        }
      });
    });
  }

  function wireDetails() {
    document.querySelectorAll("details").forEach(function (detail) {
      detail.addEventListener("toggle", function () {
        if (detail.open) {
          window.setTimeout(initMermaid, 0);
        }
      });
    });
  }

  document.addEventListener("DOMContentLoaded", function () {
    initMermaid();
    wireCopyButtons(document);
    wireConfirms(document);
    wireDetails();
  });
  document.addEventListener("htmx:afterSettle", function (event) {
    initMermaid();
    wireCopyButtons(event.target || document);
    wireConfirms(event.target || document);
  });
})();
