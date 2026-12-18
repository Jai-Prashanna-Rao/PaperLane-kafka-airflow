const $ = (id) => document.getElementById(id);
// Firebase serves a catalogue even when the presenter is offline. The live
// invitation stays in this tab and is never included in a Firebase request.
const hosted = document.documentElement.dataset.hosted === "true";
function readInvite() {
  if (!hosted) return null;
  if (location.hash.startsWith("#demo=")) {
    sessionStorage.setItem("paperlaneInvite", location.hash.slice(6));
    history.replaceState(null, "", location.pathname);
  }
  const match = /^([a-z0-9-]{1,100})\.([a-f0-9]{64})$/.exec(
    sessionStorage.getItem("paperlaneInvite") || "",
  );
  if (match) return { url: "https://" + match[1] + ".trycloudflare.com", key: match[2] };
  return null;
}
const invite = readInvite();
window.addEventListener("hashchange", () => {
  if (hosted && location.hash.startsWith("#demo=")) location.reload();
});
const preview = hosted && !invite;
let connected = !hosted, refreshing = false;
function api(path, options = {}) {
  if (!hosted) return fetch(path, options);
  if (!invite) throw Error("Open the live demo invitation.");
  return fetch(invite.url + path, {
    ...options,
    headers: { ...options.headers, Authorization: "Bearer " + invite.key },
    credentials: "omit", redirect: "error", signal: AbortSignal.timeout(25000),
  });
}
function updateCheckout() {
  $("submit").disabled = !connected || busy || !Object.keys(catalog).length;
  if (!hosted) return;
  $("submit").textContent = preview ? "Preview only" :
    !connected ? "Waiting for host" : busy ? "Sending…" : "Place demo order ↗";
  document.querySelector(".note").textContent = preview
    ? "Open the host’s invitation to place a demo order."
    : "Use a fictional alias · No payment required";
  $("customer").disabled = preview;
}
const money = (paise) =>
  new Intl.NumberFormat("en-IN", { style: "currency", currency: "INR" }).format(
    paise / 100,
  );
let catalog = {},
  busy = false;
function element(tag, text, cls) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (cls) node.className = cls;
  return node;
}
function total() {
  const sku = document.querySelector("input[name=sku]:checked")?.value;
  if (sku)
    $("total").textContent = money(
      catalog[sku].paise * Number($("quantity").value),
    );
}
async function loadCatalog() {
  const response = await fetch(hosted ? "/catalog.json" : "/api/catalog");
  if (!response.ok) throw Error();
  const data = await response.json();
  catalog = data.items;
  for (const [sku, item] of Object.entries(catalog)) {
    const label = element("label", undefined, "card " + sku);
    const radio = element("input");
    Object.assign(radio, {
      type: "radio",
      name: "sku",
      value: sku,
      checked: !$("products").children.length,
    });
    const art = element("span", undefined, "art"),
      book = element("span", undefined, "book");
    art.setAttribute("aria-hidden", "true");
    book.append(
      element("small", "Paperlane"),
      element("b", item.name.split(" ")[0]),
      element("small", item.format.split(" · ")[0]),
    );
    art.append(book);
    const info = element("span", undefined, "card-body");
    info.append(
      element("span", item.name, "product-name"),
      element("span", item.format, "format"),
      element("span", money(item.paise), "price"),
    );
    label.append(radio, art, info);
    $("products").append(label);
  }
  for (const city of data.cities) $("city").add(new Option(city, city));
  const pending = JSON.parse(
    sessionStorage.getItem("paperlaneCheckout") || "null",
  );
  if (pending && catalog[pending.sku]) {
    for (const radio of document.querySelectorAll("input[name=sku]"))
      radio.checked = radio.value === pending.sku;
    $("customer").value = pending.customer;
    $("city").value = pending.city;
    $("quantity").value = pending.quantity;
  }
  total();
  updateCheckout();
}
async function refresh() {
  if (preview) {
    $("status").textContent = "Catalogue preview";
    $("empty").textContent = "Live orders are visible during invited demo sessions.";
    return;
  }
  if (refreshing) return;
  refreshing = true;
  try {
    const response = await api("/api/orders", { cache: "no-store" });
    if (!response.ok) throw Error();
    const orders = await response.json();
    const rows = orders.map((o) => {
      const tr = element("tr"),
        ref = element("td", o.order_id.slice(0, 8));
      ref.title = o.order_id;
      ref.append(element("small", o.ordered_at.slice(0, 19).replace("T", " ")));
      tr.append(
        ref,
        ...[
          o.customer,
          o.product + " × " + o.quantity,
          o.city,
          money(o.amount_paise),
          o.partition_id + " / " + o.kafka_offset,
        ].map((v) => element("td", v)),
      );
      return tr;
    });
    $("rows").replaceChildren(...rows);
    connected = true;
    $("empty").textContent = "Waiting for the first stationery order.";
    $("empty").hidden = !!orders.length;
    $("status").textContent = "Updated " + new Date().toLocaleTimeString();
  } catch {
    if (hosted) {
      connected = false;
      $("rows").replaceChildren();
      $("empty").hidden = false;
      $("empty").textContent = "If the session has ended, ask the host for a new invitation.";
    }
    $("status").textContent = hosted ? "Host offline · retrying" : "Register unavailable · retrying";
  } finally {
    refreshing = false;
    updateCheckout();
  }
}
$("checkout").addEventListener("input", total);
$("checkout").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (busy || !connected) return;
  busy = true;
  $("submit").disabled = true;
  try {
    const details = {
      customer: $("customer").value.trim(),
      sku: document.querySelector("input[name=sku]:checked").value,
      city: $("city").value,
      quantity: Number($("quantity").value),
    };
    const prior = JSON.parse(
      sessionStorage.getItem("paperlaneCheckout") || "null",
    );
    const retry =
      prior && Object.keys(details).every((k) => prior[k] === details[k]);
    const payload = {
      ...details,
      checkout_id: retry ? prior.checkout_id : crypto.randomUUID(),
    };
    sessionStorage.setItem("paperlaneCheckout", JSON.stringify(payload));
    $("receipt").textContent = "Sending to Kafka…";
    const response = await api("/order", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const result = await response.json();
    if (!response.ok)
      throw Error(
        typeof result.detail === "string"
          ? result.detail
          : "Please check your order details.",
      );
    sessionStorage.removeItem("paperlaneCheckout");
    $("receipt").textContent =
      "Order " +
      result.order_id.slice(0, 8) +
      " received · " +
      money(result.amount_paise) +
      " · partition " +
      result.partition +
      ", offset " +
      result.offset +
      ".";
    refresh();
  } catch (error) {
    $("receipt").textContent = error.message + " You can retry this order.";
  } finally {
    busy = false;
    updateCheckout();
  }
});
loadCatalog().catch(() => {
  $("receipt").textContent = "Catalogue unavailable. Reload to try again.";
});
refresh();
if (!preview) setInterval(refresh, 3000);
