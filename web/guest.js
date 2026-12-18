// Public synthetic orders only. Never send an alias, price or credential.
function guestStore(project) {
  const base = "projects/" + project + "/databases/(default)/documents";
  const endpoint = "https://firestore.googleapis.com/v1/" + base;
  async function request(path, payload) {
    const response = await fetch(endpoint + path, {
      method: payload ? "POST" : "GET",
      headers: payload ? { "Content-Type": "application/json" } : {},
      body: JSON.stringify(payload),
      cache: "no-store", credentials: "omit", signal: AbortSignal.timeout(15000),
    });
    if (!response.ok) throw Error("Could not reach the order register.");
    return response.json();
  }

  async function save({ checkout_id, sku, quantity, city }) {
    const path = "/guestOrders/" + checkout_id;
    const fields = { sku: {stringValue: sku}, city: {stringValue: city},
      quantity: {integerValue: String(quantity)} };
    try {
      await request(":commit", {writes: [{
        update: {name: base + path, fields},
        updateTransforms: [{fieldPath:"placedAt", setToServerValue:"REQUEST_TIME"}],
        currentDocument: {exists: false},
      }]});
    } catch (err) {
      // The first write may have succeeded even if we missed its response.
      const prior = (await request(path)).fields;
      if (prior.sku.stringValue !== sku || prior.city.stringValue !== city ||
          Number(prior.quantity.integerValue) !== quantity) throw err;
    }
    return checkout_id;
  }

  let recent = [];
  async function list(catalog) {
    const query = { from: [{collectionId:"guestOrders"}], limit: 25,
      orderBy: [{field:{fieldPath:"placedAt"}, direction:"DESCENDING"},
                {field:{fieldPath:"__name__"}, direction:"DESCENDING"}] };
    if (recent.length) {
      // End immediately before the newest visible record in descending order.
      const first = recent[0];
      query.endAt = {before:true, values:[first.fields.placedAt, {referenceValue:first.name}]};
    }
    const result = await request(":runQuery", {structuredQuery:query});
    const docs = result.map(row => row.document).filter(Boolean);
    recent = docs.concat(recent).slice(0, 25);
    return recent.map(({name, fields}) => {
      const item = catalog[fields.sku.stringValue];
      const quantity = Number(fields.quantity.integerValue);
      return {order_id:name.split("/").pop(), ordered_at:fields.placedAt.timestampValue,
        customer:"Guest", product:item.name, quantity, city:fields.city.stringValue,
        amount_paise:item.paise * quantity};
    });
  }
  return { save, list };
}
