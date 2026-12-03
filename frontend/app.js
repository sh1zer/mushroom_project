const form = document.getElementById("form");
let schema;

async function getJson(url) {
  const response = await fetch(url);
  return response.json();
}

function label(feature, code) {
  const text = schema.categorical[feature].options[code];
  if (text) return text;
  if (code && code !== "missing") return code;
  return "brak";
}

function decisionBadge(decision) {
  if (decision === "NIE_JESC") return '<span class="badge bg-danger">nie jeść</span>';
  return '<span class="badge bg-success">prawdopodobnie jadalny</span>';
}

function trueClassText(trueClass) {
  if (trueClass === "p") return "trujący";
  if (trueClass === "e") return "jadalny";
  return "-";
}

function tableRow(p) {
  return `<tr>
    <td>${p.cap_diameter}</td>
    <td>${label("cap_color", p.cap_color)}</td>
    <td>${label("habitat", p.habitat)}</td>
    <td>${p.p_poison}</td>
    <td>${decisionBadge(p.decision)}</td>
    <td>${trueClassText(p.true_class)}</td>
  </tr>`;
}

async function refresh() {
  const { totals, latest } = await getJson("/api/predictions");
  document.getElementById("events").textContent = totals.events || 0;
  document.getElementById("flagged").textContent = totals.NIE_JESC || 0;
  document.getElementById("edible").textContent = totals.PRAWDOPODOBNIE_JADALNY || 0;
  document.getElementById("missed").textContent = totals.missed_poisonous || 0;
  document.getElementById("rows").innerHTML = latest.slice(0, 20).map(tableRow).join("");
  return latest;
}

function numberField(name, text) {
  return `<div class="col-md-4">
    <label class="form-label">${text}</label>
    <input class="form-control" type="number" step="0.1" min="0" name="${name}" required>
  </div>`;
}

function selectField(name, feature) {
  let options = '<option value="">brak danych</option>';
  for (const [code, text] of Object.entries(feature.options)) {
    options += `<option value="${code}">${text}</option>`;
  }
  return `<div class="col-md-3">
    <label class="form-label">${feature.label}</label>
    <select class="form-select" name="${name}">${options}</select>
  </div>`;
}

function buildForm() {
  let html = "";
  for (const [name, text] of Object.entries(schema.numeric)) html += numberField(name, text);
  for (const [name, feature] of Object.entries(schema.categorical)) html += selectField(name, feature);
  html += '<div class="col-12"><button type="submit" class="btn btn-primary">Wyślij</button></div>';
  form.innerHTML = html;
}

function showResult(text, kind) {
  const result = document.getElementById("result");
  result.className = `alert alert-${kind}`;
  result.textContent = text;
}

function readForm() {
  const body = {};
  for (const [name, value] of new FormData(form)) {
    body[name] = value === "" ? null : value;
  }
  return body;
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

form.addEventListener("submit", async (e) => {
  e.preventDefault();
  const response = await fetch("/api/observations", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(readForm()),
  });
  if (!response.ok) {
    showResult("Błąd: Kafka niedostępna.", "warning");
    return;
  }
  const { event_id } = await response.json();
  showResult("Wysłano, czekam na wynik...", "secondary");

  for (let i = 0; i < 15; i++) {
    await sleep(2000);
    const latest = await refresh();
    const p = latest.find(x => x.event_id === event_id);
    if (!p) continue;
    if (p.decision === "NIE_JESC") showResult(`P(trujący) = ${p.p_poison}: nie jeść`, "danger");
    else showResult(`P(trujący) = ${p.p_poison}: prawdopodobnie jadalny`, "success");
    return;
  }
  showResult("Brak odpowiedzi. Czy zadanie strumieniowe działa?", "warning");
});

(async () => {
  schema = await getJson("/api/schema");
  buildForm();
  refresh();
  setInterval(refresh, 2000);
})();
