const state = {
  customer: null,
  restaurant: null,
  riders: [],
  activeOrder: null,
  sseSource: null,
  simTimer: null,
  latestTelemetry: null,
  map: null,
  markers: { restaurant: null, customer: null, rider: null },
  routeLine: null,
  fittedOrderId: null,
};

const el = (id) => document.getElementById(id);

function shortId(id) {
  return id ? `${id.slice(0, 8)}...` : "None";
}

function appendLog(line) {
  const log = el("sse-log");
  const ts = new Date().toLocaleTimeString();
  const prev = log.textContent === "Waiting for events..." ? "" : log.textContent;
  log.textContent = `[${ts}] ${line}\n${prev}`.slice(0, 6000);
}

async function apiFetch(url, options = {}) {
  const resp = await fetch(url, options);
  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { raw: text };
  }
  if (!resp.ok) {
    const msg = data?.error?.message || `HTTP ${resp.status}`;
    throw new Error(`${data?.error?.code || resp.status}: ${msg}`);
  }
  return data;
}

async function signWebhook(secret, timestamp, rawBody) {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const sigBuf = await crypto.subtle.sign("HMAC", key, enc.encode(`${timestamp}.${rawBody}`));
  return Array.from(new Uint8Array(sigBuf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

function selectedRider() {
  const idx = Number(el("rider-select").value || 0);
  return state.riders[idx] || null;
}

function updatePipeline(status) {
  const steps = ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED"];
  const idx = steps.indexOf(status);
  document.querySelectorAll("#order-pipeline .step").forEach((node) => {
    const sIdx = steps.indexOf(node.dataset.step);
    node.classList.remove("done", "active");
    if (status === "CANCELLED") return;
    if (sIdx < idx || (status === "DELIVERED" && sIdx === idx)) {
      node.classList.add("done");
    } else if (sIdx === idx) {
      node.classList.add("active");
    }
  });
}

function ensureLeafletMap() {
  if (state.map || typeof L === "undefined") return state.map;
  const container = el("live-map");
  if (!container) return null;

  const map = L.map(container, {
    center: [12.9716, 77.5946],
    zoom: 13,
    zoomControl: true,
    attributionControl: false,
  });

  L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png", {
    maxZoom: 19,
    subdomains: "abcd",
  }).addTo(map);

  state.map = map;
  return map;
}

function makePinIcon(color, title) {
  return L.divIcon({
    className: "tl-pin-wrap",
    html: `<div title="${title}" style="width:14px;height:14px;border-radius:50%;background:${color};border:2px solid #0f1115;"></div>`,
    iconSize: [14, 14],
    iconAnchor: [7, 7],
  });
}

function drawMap(telemetry) {
  const map = ensureLeafletMap();
  if (!map) return;

  const bounds = [];

  if (state.restaurant) {
    const pos = [state.restaurant.lat, state.restaurant.lng];
    bounds.push(pos);
    if (!state.markers.restaurant) {
      state.markers.restaurant = L.marker(pos, { icon: makePinIcon("#f59e0b", "Restaurant") })
        .addTo(map)
        .bindPopup(`Restaurant: ${state.restaurant.name || "Kitchen"}`);
    } else {
      state.markers.restaurant.setLatLng(pos);
    }
  }

  if (telemetry && telemetry.delivery_lat != null && telemetry.delivery_lng != null) {
    const pos = [telemetry.delivery_lat, telemetry.delivery_lng];
    bounds.push(pos);
    if (!state.markers.customer) {
      state.markers.customer = L.marker(pos, { icon: makePinIcon("#3b82f6", "Customer Drop") })
        .addTo(map)
        .bindPopup("Customer Delivery Point");
    } else {
      state.markers.customer.setLatLng(pos);
    }
  }

  if (telemetry && telemetry.rider_lat != null && telemetry.rider_lng != null) {
    const pos = [telemetry.rider_lat, telemetry.rider_lng];
    bounds.push(pos);
    const label = `Rider (${telemetry.status || "LIVE"} · ETA ${telemetry.eta_minutes ?? "—"} min)`;
    if (!state.markers.rider) {
      state.markers.rider = L.marker(pos, { icon: makePinIcon("#10b981", "Rider") })
        .addTo(map)
        .bindPopup(label);
    } else {
      state.markers.rider.setLatLng(pos).setPopupContent(label);
    }
  } else if (state.markers.rider) {
    map.removeLayer(state.markers.rider);
    state.markers.rider = null;
  }

  const routeCoords = [];
  if (telemetry && telemetry.rider_lat != null && telemetry.rider_lng != null) {
    routeCoords.push([telemetry.rider_lat, telemetry.rider_lng]);
  }
  if (
    state.restaurant &&
    (!telemetry || telemetry.status !== "PICKED_UP") &&
    (!telemetry || telemetry.status !== "DELIVERED")
  ) {
    routeCoords.push([state.restaurant.lat, state.restaurant.lng]);
  }
  if (telemetry && telemetry.delivery_lat != null && telemetry.delivery_lng != null) {
    routeCoords.push([telemetry.delivery_lat, telemetry.delivery_lng]);
  }

  if (routeCoords.length >= 2) {
    if (!state.routeLine) {
      state.routeLine = L.polyline(routeCoords, { color: "#10b981", weight: 2.5, dashArray: "6, 6" }).addTo(map);
    } else {
      state.routeLine.setLatLngs(routeCoords);
    }
  } else if (state.routeLine) {
    map.removeLayer(state.routeLine);
    state.routeLine = null;
  }

  const orderId = telemetry?.order_id || state.activeOrder?.id;
  if (bounds.length >= 2 && orderId && state.fittedOrderId !== orderId) {
    map.fitBounds(bounds, { padding: [28, 28], maxZoom: 15 });
    state.fittedOrderId = orderId;
  } else if (bounds.length === 1) {
    map.setView(bounds[0], 14);
  }
}

function applyTelemetry(data) {
  state.latestTelemetry = data;
  el("m-status").textContent = data.status || "—";
  el("m-payment").textContent = data.payment_status || "—";
  el("m-distance").textContent = data.distance_km != null ? `${data.distance_km} km` : "—";
  el("m-eta").textContent = data.eta_minutes != null ? `${data.eta_minutes} min` : "—";
  el("m-rider").textContent = data.assigned_rider_id
    ? `Rider: ${shortId(data.assigned_rider_id)}`
    : "Rider: Unassigned";
  updatePipeline(data.status);
  drawMap(data);

  if (data.assigned_rider_id) {
    const matchIdx = state.riders.findIndex((r) => r.id === data.assigned_rider_id);
    if (matchIdx >= 0) {
      el("rider-select").value = String(matchIdx);
    }
  }
  refreshButtons();
}

function refreshButtons() {
  const hasActors = Boolean(state.customer && state.restaurant && state.riders.length);
  const order = state.activeOrder;
  const status = state.latestTelemetry?.status || order?.status;
  const payment = state.latestTelemetry?.payment_status || order?.payment_status;
  const assigned = state.latestTelemetry?.assigned_rider_id || order?.assigned_rider_id;

  el("btn-place-order").disabled = !hasActors;
  el("btn-pay-order").disabled = !order || payment === "PAID";
  el("btn-accept-order").disabled = !order || status !== "PLACED" || payment !== "PAID";
  el("btn-ready-order").disabled = !order || status !== "ACCEPTED";
  el("btn-ping-location").disabled = !hasActors;
  el("btn-auto-move").disabled = !hasActors || !order;
  el("btn-poll-offers").disabled = !hasActors;
  el("btn-pickup").disabled = !order || !assigned || status !== "READY";
  el("btn-deliver").disabled = !order || !assigned || status !== "PICKED_UP";
  el("btn-cancel").disabled = !order || status === "DELIVERED" || status === "CANCELLED";
}

function connectSSE(orderId) {
  if (state.sseSource) {
    state.sseSource.close();
    state.sseSource = null;
  }
  if (!orderId || !state.customer) return;

  const token = encodeURIComponent(state.customer.token);
  const source = new EventSource(`/api/orders/${orderId}/track?token=${token}`);
  state.sseSource = source;

  const badge = el("ctx-sse");
  badge.textContent = "Connected";
  badge.className = "badge badge-emerald";

  source.onmessage = (evt) => {
    try {
      const payload = JSON.parse(evt.data);
      appendLog(`${payload.event || "update"} | status=${payload.status} | eta=${payload.eta_minutes ?? "-"}m`);
      applyTelemetry(payload);
    } catch {
      appendLog(evt.data);
    }
  };

  source.onerror = () => {
    badge.textContent = "Closed";
    badge.className = "badge badge-muted";
    source.close();
    state.sseSource = null;
  };
}

el("btn-seed").addEventListener("click", async () => {
  try {
    const data = await apiFetch("/api/eval/actors", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        riders: 3,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    state.customer = data.customers[0];
    state.restaurant = data.restaurants[0];
    state.riders = data.riders;
    el("ctx-customer").textContent = shortId(state.customer.id);
    el("ctx-restaurant").textContent = `${state.restaurant.name} (${shortId(state.restaurant.id)})`;

    const sel = el("rider-select");
    sel.innerHTML = "";
    state.riders.forEach((r, idx) => {
      const opt = document.createElement("option");
      opt.value = String(idx);
      opt.textContent = `Rider ${idx + 1} (${shortId(r.id)})`;
      sel.appendChild(opt);
    });
    el("rider-lat").value = state.riders[0].lat;
    el("rider-lng").value = state.riders[0].lng;
    appendLog(`Seeded 1 customer, 1 restaurant, ${state.riders.length} riders in Redis GEO.`);
    refreshButtons();
  } catch (err) {
    appendLog(`Seed error: ${err.message}`);
  }
});

el("rider-select").addEventListener("change", () => {
  const r = selectedRider();
  if (r) {
    el("rider-lat").value = r.lat;
    el("rider-lng").value = r.lng;
  }
});

el("btn-place-order").addEventListener("click", async () => {
  try {
    const dropLat = Number((state.restaurant.lat + 0.018).toFixed(6));
    const dropLng = Number((state.restaurant.lng + 0.014).toFixed(6));
    const order = await apiFetch("/api/orders", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${state.customer.token}`,
        "Idempotency-Key": `ui-${crypto.randomUUID()}`,
      },
      body: JSON.stringify({
        restaurant_id: state.restaurant.id,
        total: 499.0,
        delivery_lat: dropLat,
        delivery_lng: dropLng,
      }),
    });
    state.activeOrder = order;
    el("ctx-order").textContent = shortId(order.id);
    el("track-order-id").value = order.id;
    el("support-order-id").value = order.id;
    applyTelemetry(order);
    connectSSE(order.id);
  } catch (err) {
    appendLog(`Place order error: ${err.message}`);
  }
});

el("btn-pay-order").addEventListener("click", async () => {
  try {
    const secret = el("webhook-secret").value.trim();
    const rawBody = JSON.stringify({
      id: `evt_ui_${crypto.randomUUID()}`,
      type: "payment.succeeded",
      data: { order_id: state.activeOrder.id, amount: state.activeOrder.total },
    });
    const ts = Math.floor(Date.now() / 1000);
    const sig = await signWebhook(secret, ts, rawBody);
    await apiFetch("/api/payments/webhook", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Signature": `t=${ts},v1=${sig}`,
      },
      body: rawBody,
    });
    appendLog("Signed payment.succeeded webhook verified (HMAC-SHA256).");
    refreshButtons();
  } catch (err) {
    appendLog(`Webhook error: ${err.message}`);
  }
});

async function transitionOrder(targetStatus, actorToken) {
  const orderId = el("track-order-id").value.trim() || state.activeOrder?.id;
  if (!orderId) return;
  try {
    await apiFetch(`/api/orders/${orderId}/status`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${actorToken}`,
      },
      body: JSON.stringify({ status: targetStatus }),
    });
  } catch (err) {
    appendLog(`Transition ${targetStatus} error: ${err.message}`);
  }
}

el("btn-accept-order").addEventListener("click", () => transitionOrder("ACCEPTED", state.restaurant.token));
el("btn-ready-order").addEventListener("click", async () => {
  await transitionOrder("READY", state.restaurant.token);
  setTimeout(pollOffers, 400);
});

el("btn-connect-sse").addEventListener("click", () => {
  const orderId = el("track-order-id").value.trim();
  if (orderId) connectSSE(orderId);
});

el("btn-refresh-order").addEventListener("click", async () => {
  const orderId = el("track-order-id").value.trim();
  if (!orderId || !state.customer) return;
  try {
    const order = await apiFetch(`/api/orders/${orderId}`, {
      headers: { Authorization: `Bearer ${state.customer.token}` },
    });
    state.activeOrder = order;
    applyTelemetry(order);
  } catch (err) {
    appendLog(`Fetch order error: ${err.message}`);
  }
});

el("btn-clear-sse").addEventListener("click", () => {
  el("sse-log").textContent = "Waiting for events...";
});

async function sendRiderPing(lat, lng) {
  const rider = selectedRider();
  if (!rider) return;
  try {
    const res = await apiFetch(`/api/riders/${rider.id}/location`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${rider.token}`,
      },
      body: JSON.stringify({ lat, lng }),
    });
    rider.lat = lat;
    rider.lng = lng;
    appendLog(`Rider ping (${lat.toFixed(4)}, ${lng.toFixed(4)}) -> ${res.published_orders} stream(s)`);
  } catch (err) {
    appendLog(`Location ping error: ${err.message}`);
  }
}

el("btn-ping-location").addEventListener("click", () => {
  sendRiderPing(Number(el("rider-lat").value), Number(el("rider-lng").value));
});

el("btn-auto-move").addEventListener("click", () => {
  if (state.simTimer) {
    clearInterval(state.simTimer);
    state.simTimer = null;
    el("btn-auto-move").textContent = "Start Route Sim";
    return;
  }
  el("btn-auto-move").textContent = "Stop Route Sim";
  state.simTimer = setInterval(() => {
    const targetLat = state.latestTelemetry?.delivery_lat ?? state.activeOrder?.delivery_lat;
    const targetLng = state.latestTelemetry?.delivery_lng ?? state.activeOrder?.delivery_lng;
    if (targetLat == null) return;
    const curLat = Number(el("rider-lat").value);
    const curLng = Number(el("rider-lng").value);
    const nextLat = curLat + (targetLat - curLat) * 0.25;
    const nextLng = curLng + (targetLng - curLng) * 0.25;
    el("rider-lat").value = nextLat.toFixed(6);
    el("rider-lng").value = nextLng.toFixed(6);
    sendRiderPing(nextLat, nextLng);
  }, 1500);
});

async function pollOffers() {
  const rider = selectedRider();
  if (!rider) return;
  try {
    const res = await apiFetch(`/api/riders/${rider.id}/offers`, {
      headers: { Authorization: `Bearer ${rider.token}` },
    });
    const list = el("offers-list");
    el("offer-count").textContent = String(res.offers.length);
    if (!res.offers.length) {
      list.innerHTML = '<p class="empty-hint">No pending offers for this rider right now.</p>';
      return;
    }
    list.innerHTML = "";
    res.offers.forEach((offer) => {
      const card = document.createElement("div");
      card.className = "offer-card";
      card.innerHTML = `
        <div class="offer-meta">
          <code>Offer ${shortId(offer.offer_id)}</code>
          <span class="mono-small">Order ${shortId(offer.order_id)}</span>
        </div>
        <div class="inline-controls">
          <button class="btn btn-emerald btn-sm" data-act="accept">Accept</button>
          <button class="btn btn-danger btn-sm" data-act="reject">Reject</button>
        </div>
      `;
      card.querySelector('[data-act="accept"]').addEventListener("click", async () => {
        try {
          await apiFetch(`/api/riders/${rider.id}/offers/${offer.offer_id}/accept`, {
            method: "POST",
            headers: { Authorization: `Bearer ${rider.token}` },
          });
          appendLog(`Rider accepted offer ${shortId(offer.offer_id)}`);
          pollOffers();
        } catch (err) {
          appendLog(`Accept failed: ${err.message}`);
        }
      });
      card.querySelector('[data-act="reject"]').addEventListener("click", async () => {
        try {
          await apiFetch(`/api/riders/${rider.id}/offers/${offer.offer_id}/reject`, {
            method: "POST",
            headers: { Authorization: `Bearer ${rider.token}` },
          });
          appendLog(`Rider rejected offer ${shortId(offer.offer_id)}`);
          pollOffers();
        } catch (err) {
          appendLog(`Reject failed: ${err.message}`);
        }
      });
      list.appendChild(card);
    });
  } catch (err) {
    appendLog(`Poll offers error: ${err.message}`);
  }
}

el("btn-poll-offers").addEventListener("click", pollOffers);

el("btn-pickup").addEventListener("click", () => {
  const rider = selectedRider();
  if (rider) transitionOrder("PICKED_UP", rider.token);
});

el("btn-deliver").addEventListener("click", () => {
  const rider = selectedRider();
  if (rider) transitionOrder("DELIVERED", rider.token);
});

el("btn-cancel").addEventListener("click", () => {
  if (state.restaurant) transitionOrder("CANCELLED", state.restaurant.token);
});

function appendChatMessage(role, text, meta = "") {
  const box = el("chat-history");
  const msg = document.createElement("div");
  msg.className = `chat-msg ${role === "user" ? "chat-user" : "chat-assistant"}`;
  msg.textContent = text;
  if (meta) {
    const tools = document.createElement("div");
    tools.className = "chat-tools";
    tools.textContent = meta;
    msg.appendChild(tools);
  }
  box.appendChild(msg);
  box.scrollTop = box.scrollHeight;
}

document.querySelectorAll(".chip").forEach((chip) => {
  chip.addEventListener("click", () => {
    el("support-question").value = chip.dataset.q;
    el("support-form").requestSubmit();
  });
});

el("support-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const question = el("support-question").value.trim();
  const orderId = el("support-order-id").value.trim() || state.activeOrder?.id || null;
  if (!question) return;
  if (!state.customer) {
    appendChatMessage("assistant", "Seed actors first so an authenticated customer token is available.");
    return;
  }

  appendChatMessage("user", question);
  el("support-question").value = "";

  try {
    const res = await apiFetch("/api/support/ask", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${state.customer.token}`,
      },
      body: JSON.stringify({ order_id: orderId, question }),
    });
    const badge = el("support-delay-badge");
    badge.textContent = res.delay_classification;
    badge.className = "badge badge-amber";
    const toolsText = res.tool_calls_executed?.length
      ? `tools: ${res.tool_calls_executed.join(" -> ")}`
      : "";
    appendChatMessage("assistant", res.answer, toolsText);
  } catch (err) {
    appendChatMessage("assistant", `Error: ${err.message}`);
  }
});

window.addEventListener("DOMContentLoaded", ensureLeafletMap);
