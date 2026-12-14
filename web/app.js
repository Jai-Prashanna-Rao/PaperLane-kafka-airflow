const $ = (id) => document.getElementById(id);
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
  const response = await fetch("/api/catalog");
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
  $("submit").disabled = false;
}
async function refresh() {
  try {
    const response = await fetch("/api/orders", { cache: "no-store" });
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
    $("empty").hidden = !!orders.length;
    $("status").textContent = "Updated " + new Date().toLocaleTimeString();
  } catch {
    $("status").textContent = "Register unavailable · retrying";
  }
}
$("checkout").addEventListener("input", total);
$("checkout").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (busy) return;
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
    const response = await fetch("/order", {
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
    $("submit").disabled = false;
  }
});
loadCatalog().catch(() => {
  $("receipt").textContent = "Catalogue unavailable. Reload to try again.";
});
refresh();
setInterval(refresh, 3000);
