const tenantsBody = document.querySelector("#tenants");
const jobsBody = document.querySelector("#jobs");
const jobsEmpty = document.querySelector("#jobs-empty");
const statusLine = document.querySelector("#status-line");
const submitResult = document.querySelector("#submit-result");
const form = document.querySelector("#submit-form");
const refresh = document.querySelector("#refresh");

function cpu(value) {
  if (value === null || value === undefined) return "—";
  return String(value);
}

function memory(value) {
  if (value === null || value === undefined) return "—";
  const gib = 1024 * 1024 * 1024;
  const mib = 1024 * 1024;
  if (value % gib === 0) return (value / gib) + " GiB";
  if (value % mib === 0) return (value / mib) + " MiB";
  return value + " B";
}

function cell(text) {
  const td = document.createElement("td");
  td.textContent = text;
  return td;
}

function render(status) {
  tenantsBody.replaceChildren();
  jobsBody.replaceChildren();
  if (!status.tenants || status.tenants.length === 0) {
    const row = document.createElement("tr");
    const td = cell("No tenant quota is visible.");
    td.colSpan = 5;
    row.append(td);
    tenantsBody.append(row);
  } else {
    for (const tenant of status.tenants) {
      const row = document.createElement("tr");
      row.append(
        cell(tenant.name),
        cell(cpu(tenant.quotaCpu)),
        cell(memory(tenant.quotaMemory)),
        cell(cpu(tenant.Qcpu)),
        cell(memory(tenant.Qmemory))
      );
      tenantsBody.append(row);
    }
  }
  const jobs = status.jobs || [];
  jobsEmpty.hidden = jobs.length > 0;
  for (const job of jobs) {
    const row = document.createElement("tr");
    const phase = cell(job.phase);
    phase.className = "phase " + job.phase;
    row.append(
      cell(job.id),
      cell(job.tenant),
      cell(job.engine),
      cell(cpu(job.weight)),
      cell(String(job.requestReplicas)),
      cell(String(job.allocationReplicas)),
      cell(String(job.limitReplicas)),
      cell(cpu(job.usageCpu)),
      cell(memory(job.usageMemory)),
      phase,
      cell(job.queuePosition == null ? "—" : String(job.queuePosition))
    );
    jobsBody.append(row);
  }
  statusLine.textContent = "quota and Q come from the tenant ResourceQuota and cluster capacity.";
}

async function loadStatus() {
  statusLine.textContent = "Reading tenants and jobs…";
  try {
    const response = await fetch("/api/status");
    const body = await response.json();
    if (!response.ok) {
      statusLine.textContent = body.error || "Status is unavailable.";
      tenantsBody.replaceChildren();
      jobsBody.replaceChildren();
      jobsEmpty.hidden = true;
      return;
    }
    render(body);
  } catch (error) {
    statusLine.textContent = "Status is unavailable.";
  }
}

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = form.querySelector("button[type=submit]");
  button.disabled = true;
  submitResult.className = "result";
  submitResult.textContent = "Submitting…";
  try {
    const response = await fetch("/api/jobs", { method: "POST", body: new FormData(form) });
    const body = await response.json();
    if (!response.ok) {
      submitResult.className = "result error";
      submitResult.textContent = body.error || "Submit failed.";
    } else {
      submitResult.className = "result ok";
      const queue = body.queuePosition == null ? "" : ", queue " + body.queuePosition;
      const initial = body.initialReplicas == null ? "" : ", initial replicas " + body.initialReplicas;
      submitResult.textContent = "Accepted " + body.jobId + " phase " + body.phase + initial + ", limit " + body.limitReplicas + queue + ".";
      form.querySelector("input[name=script]").value = "";
    }
    await loadStatus();
  } catch (error) {
    submitResult.className = "result error";
    submitResult.textContent = "Submit failed.";
  } finally {
    button.disabled = false;
  }
});

refresh.addEventListener("click", loadStatus);
loadStatus();
setInterval(loadStatus, 15000);
