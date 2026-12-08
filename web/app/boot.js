// Runs before anything else: applies the saved theme and draws the loader's growth
// rings, so the first paint is the page, not a blank box, while the 6.9 MB
// simulator downloads. Each ring appears as its share of the bytes arrives.
(function () {
  try {
    var t = localStorage.getItem("heartwood-theme");
    if (t === "light" || t === "dark") document.documentElement.setAttribute("data-theme", t);
  } catch (e) { /* storage may be unavailable; the system theme applies */ }

  var svg = document.getElementById("loadrings");
  if (!svg) return;
  var NS = "http://www.w3.org/2000/svg";
  var N = 16;
  var rings = [];
  function el(name, attrs) {
    var e = document.createElementNS(NS, name);
    for (var k in attrs) e.setAttribute(k, attrs[k]);
    return e;
  }
  svg.appendChild(el("circle", { cx: 120, cy: 120, r: 112, fill: "var(--bark)", opacity: ".08" }));
  var s = 7;
  function rnd() { s = (s * 16807) % 2147483647; return s / 2147483647; }
  for (var i = 1; i <= N; i++) {
    var r = 104 * Math.sqrt(i / N);
    var d = "";
    for (var k = 0; k <= 48; k++) {
      var a = (k / 48) * Math.PI * 2;
      var rr = r * (1 + (rnd() - 0.5) * 0.04);
      d += (k ? "L" : "M") + (120 + Math.cos(a) * rr).toFixed(1) + " " + (120 + Math.sin(a) * rr).toFixed(1);
    }
    var p = el("path", { d: d + "Z", fill: "none", stroke: i === N ? "var(--bark)" : "var(--heart)", "stroke-width": i === N ? 5 : 1.6,
      "stroke-linejoin": "round", pathLength: 1, "stroke-dasharray": 1, "stroke-dashoffset": 1, opacity: i % 2 ? 0.9 : 0.55 });
    p.style.transition = "stroke-dashoffset .9s cubic-bezier(.2,.8,.3,1)";
    svg.appendChild(p);
    rings.push(p);
  }
  var core = el("circle", { cx: 120, cy: 120, r: 0, fill: "var(--heart)" });
  core.style.transition = "r .6s ease";
  svg.insertBefore(core, svg.childNodes[1]);
  var pith = el("circle", { cx: 121, cy: 119, r: 5, fill: "var(--sap)" });
  svg.appendChild(pith);
  window.__loader = {
    set: function (f) {
      f = Math.max(0, Math.min(1, f));
      var n = Math.round(f * N);
      for (var i = 0; i < N; i++) rings[i].setAttribute("stroke-dashoffset", i < n ? 0 : 1);
      core.setAttribute("r", (104 * Math.sqrt(Math.max(0, n - 2) / N) * 0.92).toFixed(1));
    },
  };
  window.__loader.set(0.06);
})();
