/* Offline dashboard client behaviour: Mermaid, clipboard, confirms, submit feedback. */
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

  function fallbackCopy(text) {
    var area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    var copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (err) {
      copied = false;
    }
    document.body.removeChild(area);
    return copied;
  }

  function wireCopyButtons(root) {
    var buttons = (root || document).querySelectorAll("[data-copy]");
    buttons.forEach(function (button) {
      if (button.__ecoCopyWired) {
        return;
      }
      button.__ecoCopyWired = true;
      if (!button.getAttribute("data-label")) {
        button.setAttribute("data-label", button.textContent || "Copy");
      }
      button.addEventListener("click", function () {
        var text = button.getAttribute("data-copy") || "";
        var done = function (ok) {
          var original = button.getAttribute("data-label") || "Copy";
          button.textContent = ok ? "Copied" : "Copy failed";
          button.classList.toggle("copied", ok);
          window.setTimeout(function () {
            button.textContent = original;
            button.classList.remove("copied");
          }, 1500);
        };
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(text).then(
            function () {
              done(true);
            },
            function () {
              done(fallbackCopy(text));
            }
          );
        } else {
          done(fallbackCopy(text));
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
    var buttons = (root || document).querySelectorAll("button[data-confirm]");
    buttons.forEach(function (button) {
      if (button.__ecoConfirmWired) {
        return;
      }
      button.__ecoConfirmWired = true;
      button.addEventListener("click", function (event) {
        var message = button.getAttribute("data-confirm") || "Are you sure?";
        if (!window.confirm(message)) {
          event.preventDefault();
          event.stopImmediatePropagation();
        }
      });
    });
  }

  function wireSubmitFeedback(root) {
    var forms = (root || document).querySelectorAll("form:not([method='get'])");
    forms.forEach(function (form) {
      if (form.__ecoSubmitWired) {
        return;
      }
      form.__ecoSubmitWired = true;
      form.addEventListener("submit", function (event) {
        if (event.defaultPrevented || event.submitter && event.submitter.disabled) {
          return;
        }
        var submitter = event.submitter || null;
        var buttons = form.querySelectorAll("button[type='submit']");
        form.classList.add("is-submitting");
        if (submitter) {
          submitter.classList.add("is-loading");
        }
        window.setTimeout(function () {
          buttons.forEach(function (button) {
            if (!button.classList.contains("ghost")) {
              button.setAttribute("aria-busy", "true");
            }
          });
        }, 0);
      });
    });
  }

  function wireDetails() {
    document.querySelectorAll("details").forEach(function (detail) {
      if (detail.__ecoDetailsWired) {
        return;
      }
      detail.__ecoDetailsWired = true;
      detail.addEventListener("toggle", function () {
        if (detail.open) {
          window.setTimeout(initMermaid, 0);
        }
      });
    });
  }

  function wireAll(root) {
    initMermaid();
    wireCopyButtons(root);
    wireConfirms(root);
    wireSubmitFeedback(root);
    wireDetails();
  }

  document.addEventListener("DOMContentLoaded", function () {
    wireAll(document);
  });
  document.addEventListener("htmx:afterSettle", function (event) {
    wireAll(event.target || document);
  });
})();
