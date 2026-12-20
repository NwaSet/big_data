"use strict";

const bands = [
  ["À l’heure ou en avance", "À l’heure"],
  ["Plus de 0 à moins de 5 min", "< 5 min"],
  ["5 à moins de 10 min", "5–10 min"],
  ["10 à moins de 15 min", "10–15 min"],
  ["15 min ou plus", "15 min et +"],
];
const byId = id => document.getElementById(id);
const clock = options => new Intl.DateTimeFormat("fr-BE", { timeZone: "Europe/Brussels", ...options });
const time = clock({ hour: "2-digit", minute: "2-digit" });
const seconds = clock({ hour: "2-digit", minute: "2-digit", second: "2-digit" });
const date = clock({ day: "2-digit", month: "2-digit", year: "numeric" });
const normalized = text => text.normalize("NFD").replace(/\p{M}|\s/gu, "").toLowerCase();
const count = (n, label) => n + " " + label + (n > 1 ? "s" : "");
const rank = train => bands.findIndex(([name]) => name === train.band);
const color = level => level < 0 ? "unknown" : "b" + level;
const byTime = (a, b) => Date.parse(a.arrival) - Date.parse(b.arrival) || a.train.localeCompare(b.train);
const sorters = {
  time: byTime,
  delay: (a, b) => rank(b) - rank(a) || byTime(a, b),
  station: (a, b) => a.station.localeCompare(b.station, "fr") || byTime(a, b),
};

const map = L.map("map", { zoomControl: false, zoomSnap: 0.25, minZoom: 3, maxZoom: 19 })
  .setView([50.47, 4.86], 9);
map.attributionControl.setPrefix(false);
const tiles = L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
  attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
}).addTo(map);
const markers = new Map();
const filters = new Set();
const popup = L.popup({ maxWidth: 310, offset: [0, -13], autoPanPaddingTopLeft: [8, 8],
  autoPanPaddingBottomRight: [8, 96] });
let data = {trains: []};
let selected = null;
let tileError = false;
let failed = false;
let autoFit = true;

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text != null) node.textContent = text;
  return node;
}

function icon(name) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const use = document.createElementNS(svg.namespaceURI, "use");
  use.setAttribute("href", "#" + name + "-icon");
  svg.setAttribute("aria-hidden", "true");
  svg.append(use);
  return svg;
}

function trainLine(train) {
  const line = el("div", "line");
  const code = el("span", "train", train.train.replace(/^([A-Z]+)(\d)/, "$1 $2"));
  code.prepend(icon("train"));
  const arrival = el("span", "time", time.format(new Date(train.arrival)));
  arrival.title = "Arrivée prévue à l’horaire";
  arrival.prepend(icon("clock"));
  const level = rank(train);
  const badge = el("span", "tag " + color(level), bands[level]?.[1] ?? train.band);
  badge.title = train.band;
  line.append(code, arrival, badge);
  return line;
}

function row(train) {
  const button = el("button", "row");
  button.dataset.station = train.id;
  const route = el("div", "route");
  route.title = train.origin + " → " + train.station;
  route.append(el("span", "", train.origin), icon("arrow"), el("strong", "", train.station));
  button.append(trainLine(train), route);
  button.onclick = () => showStation(train.id, train.train);
  return button;
}

function highlight(id) {
  selected = id;
  for (const button of byId("list").children) {
    button.classList.toggle("selected", button.dataset.station === id);
  }
}

function showStation(id, focusTrain) {
  const { marker, trains } = markers.get(id);
  const station = trains[0];
  const content = el("div");
  content.append(el("h3", "", station.station), el("div", "subtle",
    station.lat.toFixed(6) + "°, " + station.lon.toFixed(6) + "°"));
  const details = el("div", "popup-trains");
  L.DomEvent.disableScrollPropagation(details);
  const ordered = [...trains].sort((a,b) => (b.train === focusTrain) - (a.train === focusTrain) || byTime(a,b));
  for (const train of ordered) {
    const item = el("div", "detail");
    item.append(trainLine(train), el("div", "", "Depuis " + train.origin),
      el("div", "subtle", "Observation à " + seconds.format(new Date(train.observed))));
    details.append(item);
  }
  content.append(details);
  popup.setLatLng(marker.getLatLng()).setContent(content).openOn(map);
  highlight(id);
}
map.on("popupclose", () => highlight(null));

function addStation(trains) {
  const { id, station, lat, lon } = trains[0];
  const level = Math.max(...trains.map(rank));
  const size = trains.length > 1 ? 30 : 21;
  const dot = L.divIcon({ className: "dot " + color(level), iconSize: [size, size],
    html: trains.length > 1 ? String(trains.length) : "" });
  const marker = L.marker([lat, lon], { icon: dot, riseOnHover: true, title: station,
    zIndexOffset: level * 1000 + (trains.length > 1 ? 5000 : 0) });
  marker.bindTooltip(el("span", "", station), {
    permanent: true, direction: "top", offset: [0, -size / 2 - 7], className: "station", opacity: 1,
  });
  marker.on("click", () => showStation(id));
  marker.addTo(map);
  marker.getElement().setAttribute("aria-label", station + ", " + count(trains.length, "train"));
  markers.set(id, { marker, trains });
}

// Try four sides of each marker without moving the station coordinates.
function arrangeLabels() {
  const entries = Array.from(markers.values());
  const occupied = entries.map(({marker}) => marker.getElement().getBoundingClientRect());
  const bounds = byId("map").getBoundingClientRect();
  for (const control of document.querySelectorAll(".legend, .controls")) {
    occupied.push(control.getBoundingClientRect());
  }
  entries.sort((a,b) => b.trains.length - a.trains.length);
  for (const {marker} of entries) {
    const label = marker.getTooltip().getElement();
    if (!label) continue;
    const dot = marker.getElement().getBoundingClientRect();
    const x = (dot.left + dot.right - label.offsetWidth) / 2;
    const y = (dot.top + dot.bottom - label.offsetHeight) / 2;
    const positions = [[x, dot.top - label.offsetHeight - 8], [x, dot.bottom + 8],
      [dot.right + 8, y], [dot.left - label.offsetWidth - 8, y]];
    label.style.visibility = "hidden";
    label.style.translate = "";
    const start = label.getBoundingClientRect();
    for (const [left, top] of positions) {
      const right = left + start.width, bottom = top + start.height;
      if (left < bounds.left || top < bounds.top || right > bounds.right || bottom > bounds.bottom) continue;
      if (occupied.some(r => r.left < right + 3 && r.right > left - 3 &&
        r.bottom > top - 3 && r.top < bottom + 3)) continue;
      label.style.translate = Math.round(left - start.left) + "px " + Math.round(top - start.top) + "px";
      label.style.visibility = "";
      occupied.push({left, top, right, bottom});
      break;
    }
  }
}

function fitMap() {
  autoFit = true;
  if (!markers.size) return;
  const positions = Array.from(markers.values(), ({marker}) => marker.getLatLng());
  const compact = map.getSize().x < 570;
  map.fitBounds(positions, {
    paddingTopLeft: compact ? [49, 60] : [110, 94],
    paddingBottomRight: compact ? [56, 95] : [110, 146],
    maxZoom: 11, animate: false,
  });
  autoFit = true;
}
map.on("dragstart zoomstart", () => { autoFit = false; });
map.on("moveend", arrangeLabels);
new ResizeObserver(() => {
  map.invalidateSize();
  if (!selected && autoFit) fitMap();
}).observe(byId("map"));
document.fonts.ready.then(arrangeLabels);

function render(refit = false) {
  const query = normalized(byId("search").value);
  const trains = data.trains.filter(t =>
    (!filters.size || filters.has(rank(t))) &&
    [t.station, t.origin, t.train].some(value => normalized(value || "").includes(query))
  ).sort(sorters[byId("sort").value]);
  const groups = new Map();
  for (const train of trains) {
    if (!groups.has(train.id)) groups.set(train.id, []);
    groups.get(train.id).push(train);
  }
  byId("count").textContent = count(trains.length,"train") + " · " + count(groups.size,"gare");
  byId("list").replaceChildren(...trains.map(row));
  if (!trains.length) {
    byId("list").append(el("div", "empty", data.trains.length ?
      "Aucun train ne correspond à ces filtres." : "Aucune prédiction disponible pour le moment."));
  }
  byId("all").hidden = !filters.size;
  [...byId("bands").children].forEach((button, i) => {
    button.setAttribute("aria-pressed", !filters.size || filters.has(i));
  });
  const initial = !markers.size;
  markers.forEach(({marker}) => marker.remove());
  markers.clear();
  groups.forEach(addStation);
  if (refit || initial || (autoFit && !selected)) fitMap();
  if (selected && markers.has(selected)) showStation(selected);
  else map.closePopup();
  arrangeLabels();
}

function notice() {
  const messages = [];
  if (failed) messages.push("Actualisation impossible. Nouvelle tentative dans 30 s.");
  if (tileError) messages.push("Fond de carte indisponible. Vérifiez la connexion Internet.");
  if (data.skipped) messages.push(count(data.skipped,"prédiction") + " sans données valides.");
  byId("notice").hidden = !messages.length;
  byId("notice").textContent = messages.join(" ");
}

tiles.on("tileerror", () => { tileError = true; notice(); });
tiles.on("tileload", () => { tileError = false; notice(); });

async function refresh() {
  if (byId("refresh").disabled) return;
  byId("refresh").disabled = true;
  const mode = byId("mode");
  try {
    const response = await fetch("/api/predictions", { signal: AbortSignal.timeout(9000) });
    if (!response.ok) throw new Error(response.statusText);
    const next = await response.json();
    const changed = JSON.stringify(next) !== JSON.stringify(data);
    const refit = next.source !== data.source;
    data = next;
    failed = false;
    const latest = Math.max(...data.trains.map(t => Date.parse(t.observed)));
    mode.className = data.source;
    if (data.source === "live") {
      mode.textContent = "En direct";
      mode.title = "Dernière observation à " + seconds.format(latest);
      byId("updated").textContent = "Actualisé à " + seconds.format(new Date());
    } else {
      mode.textContent = data.trains.length ? "Archive" : "En attente";
      mode.title = data.fallback === "offline" ? "Neo4j indisponible" : "Aucune prédiction depuis 15 minutes";
      byId("updated").textContent = data.trains.length ? date.format(latest) + " · " + time.format(latest) : "";
    }
    if (changed) render(refit);
  } catch (error) {
    console.error(error);
    failed = true;
    mode.className = "";
    mode.textContent = "Hors ligne";
  } finally {
    byId("refresh").disabled = false;
    notice();
  }
}

bands.forEach(([name, label], index) => {
  const button = el("button", "filter b" + index, label);
  button.title = name;
  button.onclick = () => {
    if (filters.has(index)) filters.delete(index);
    else filters.add(index);
    if (filters.size === bands.length) filters.clear();
    render(true);
  };
  byId("bands").append(button);
});
byId("all").onclick = () => { filters.clear(); render(true); };
byId("search").oninput = () => render(true);
byId("sort").onchange = () => render();
byId("plus").onclick = () => map.zoomIn();
byId("minus").onclick = () => map.zoomOut();
byId("fit").onclick = () => { map.closePopup(); fitMap(); };
byId("refresh").onclick = refresh;
byId("info").onclick = () => byId("about").showModal();
refresh();
setInterval(refresh, 30000);
