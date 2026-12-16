function prepareSetup() {
  const form = document.querySelector("#setup-flow form");
  if (!form) return;
  const fields = form.elements;
  const presets = form.querySelector(".presets");
  if (presets) {
    const choices = [...presets.querySelectorAll("input")];
    const matchProvider = () => {
      const url = fields.base_url.value.trim().replace(/\/+$/, "");
      (choices.find(choice => choice.dataset.url === url) ?? choices.at(-1)).checked = true;
    };
    matchProvider();
    presets.hidden = false;
    presets.addEventListener("change", event => {
      const preset = event.target.dataset;
      fields.api_key.value = "";
      fields.api.value = preset.api;
      fields.base_url.value = preset.url;
      fields.model.value = preset.model;
    });
    fields.base_url.addEventListener("input", () => {
      fields.api_key.value = "";
      matchProvider();
    });
  } else {
    const updateOptions = () => {
      fields.memory.disabled = !fields.share_key.checked;
      if (fields.memory.disabled) fields.memory.checked = false;
      fields.perception.disabled = !fields.memory.checked;
      if (fields.perception.disabled) fields.perception.checked = false;
      fields.support.disabled = !fields.memory.checked;
      if (fields.support.disabled) fields.support.checked = false;
      fields.support_perception.disabled = !fields.support.checked || !fields.perception.checked;
      if (fields.support_perception.disabled) fields.support_perception.checked = false;
      fields.proactive.disabled = !fields.support.checked;
      if (fields.proactive.disabled) fields.proactive.checked = false;
    };
    updateOptions();
    form.addEventListener("change", updateOptions);
  }
}

prepareSetup();
document.addEventListener("htmx:afterSwap", () => {
  prepareSetup();
  document.getElementById("step-title").focus();
});
function showSetupError(event) {
  const alert = document.querySelector("#setup-flow [role=alert]");
  alert.textContent = event.detail.xhr.status === 403
    ? "登录或表单已失效，请刷新页面后重试。"
    : "请求中断，请检查服务是否已启动，然后刷新页面。";
  alert.hidden = false;
  alert.scrollIntoView({ block: "nearest" });
}
document.addEventListener("htmx:sendError", showSetupError);
document.addEventListener("htmx:responseError", showSetupError);
