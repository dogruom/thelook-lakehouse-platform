"use strict";
// Renders data/showcase.json (or data/showcase.sample.json for local preview) with inline SVG.
// No external requests, no innerHTML: every value from the JSON goes through textContent.
(function () {
  var SVG = "http://www.w3.org/2000/svg";
  var FIXED = { brand_alpha: 1, brand_beta: 2, brand_gamma: 3, brand_delta: 4 };
  var LAYERS = [["bronze", "Bronze"], ["dlq", "DLQ"], ["silver_accepted", "Silver (accepted)"]];
  var SEGMENTS = ["champions", "loyal", "promising", "at_risk", "hibernating"];

  function el(tag, attrs, text) {
    var n = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) { n.setAttribute(k, attrs[k]); });
    if (text !== undefined && text !== null) n.textContent = text;
    return n;
  }
  function sv(tag, attrs, text) {
    var n = document.createElementNS(SVG, tag);
    Object.keys(attrs || {}).forEach(function (k) { n.setAttribute(k, String(attrs[k])); });
    if (text !== undefined && text !== null) n.textContent = text;
    return n;
  }
  function fmt(v) { return v === null || v === undefined ? "\u2013" : Number(v).toLocaleString("en-US"); }
  function pct(v) { return v === null || v === undefined ? "\u2013" : (v * 100).toFixed(2) + "%"; }
  function byId(id) { return document.getElementById(id); }
  function clear(n) { while (n.firstChild) n.removeChild(n.firstChild); }

  function brandClass(brands) {
    var map = {}, next = 5;
    brands.forEach(function (b) { map[b] = FIXED[b] || (next <= 6 ? next++ : 6); });
    return function (b) { return "c" + (map[b] || 6); };
  }

  function niceMax(v) {
    if (v <= 0) return 1;
    var p = Math.pow(10, Math.floor(Math.log10(v))), f = v / p;
    return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
  }

  // series: [{name, cls, values:[n per category]}]; stacked draws the series on top of each other.
  function barChart(host, o) {
    var W = 720, H = 340, L = 64, R = 12, T = 34, B = 56, pw = W - L - R, ph = H - T - B;
    var totals = o.categories.map(function (_, i) {
      return o.stacked
        ? o.series.reduce(function (s, x) { return s + (x.values[i] || 0); }, 0)
        : Math.max.apply(null, o.series.map(function (x) { return x.values[i] || 0; }));
    });
    var max = niceMax(Math.max.apply(null, totals.concat([0])));
    var svg = sv("svg", { viewBox: "0 0 " + W + " " + H, role: "img", "aria-label": o.title });
    svg.appendChild(sv("title", {}, o.title));
    svg.appendChild(sv("text", { x: L, y: 18, "class": "title" }, o.title));
    for (var t = 0; t <= 4; t++) {
      var y = T + ph - (ph * t) / 4;
      svg.appendChild(sv("line", { x1: L, x2: W - R, y1: y, y2: y, "class": "grid" }));
      svg.appendChild(sv("text", { x: L - 6, y: y + 4, "text-anchor": "end", "class": "axis" }, o.tick((max * t) / 4)));
    }
    var gw = pw / o.categories.length;
    o.categories.forEach(function (cat, i) {
      var gx = L + i * gw, inner = gw * 0.7, x0 = gx + (gw - inner) / 2;
      if (o.stacked) {
        var acc = 0;
        o.series.forEach(function (s) {
          var v = s.values[i] || 0, h = (v / max) * ph;
          if (v > 0) {
            var r = sv("rect", { x: x0, y: T + ph - ((acc + v) / max) * ph, width: inner, height: Math.max(h, 1), "class": s.cls });
            r.appendChild(sv("title", {}, s.name + ", " + cat + ": " + o.tick(v)));
            svg.appendChild(r);
          }
          acc += v;
        });
      } else {
        var bw = inner / o.series.length;
        o.series.forEach(function (s, j) {
          var v = s.values[i], h = ((v || 0) / max) * ph;
          if (v !== null && v !== undefined) {
            var r = sv("rect", { x: x0 + j * bw, y: T + ph - h, width: Math.max(bw - 2, 1), height: Math.max(h, v > 0 ? 1 : 0), "class": s.cls });
            r.appendChild(sv("title", {}, s.name + ", " + cat + ": " + o.tick(v)));
            svg.appendChild(r);
          }
        });
      }
      svg.appendChild(sv("text", { x: gx + gw / 2, y: T + ph + 18, "text-anchor": "middle" }, cat));
    });
    svg.appendChild(sv("line", { x1: L, x2: W - R, y1: T + ph, y2: T + ph, stroke: "currentColor", "class": "grid" }));
    svg.appendChild(sv("text", { x: L + pw / 2, y: H - 8, "text-anchor": "middle", "class": "muted" }, o.xLabel));
    svg.appendChild(sv("text", { x: 14, y: T + ph / 2, "text-anchor": "middle", "class": "muted", transform: "rotate(-90 14 " + (T + ph / 2) + ")" }, o.yLabel));
    clear(host);
    var legend = el("div", { "class": "legend" });
    o.series.forEach(function (s) {
      var item = el("span");
      item.appendChild(el("i", { "class": s.cls }));
      item.appendChild(document.createTextNode(s.name));
      legend.appendChild(item);
    });
    host.appendChild(legend);
    host.appendChild(svg);
  }

  function table(host, caption, cols, rows) {
    clear(host);
    var t = el("table");
    t.appendChild(el("caption", {}, caption));
    var head = el("tr");
    cols.forEach(function (c, i) { head.appendChild(el("th", { scope: "col", "class": i === 0 ? "l" : "" }, c.label)); });
    var thead = el("thead"); thead.appendChild(head); t.appendChild(thead);
    var body = el("tbody");
    rows.forEach(function (r) {
      var tr = el("tr");
      cols.forEach(function (c, i) {
        var td = el("td", { "class": (i === 0 ? "l " : "") + (c.cls ? c.cls(r) : "") }, c.get(r));
        tr.appendChild(td);
      });
      body.appendChild(tr);
    });
    t.appendChild(body); host.appendChild(t);
  }

  function kpi(host, value, label, cls) {
    var d = el("div", { "class": "kpi " + (cls || "") });
    d.appendChild(el("div", { "class": "v" }, value));
    d.appendChild(el("div", { "class": "l" }, label));
    host.appendChild(d);
  }

  function safeUrl(u) { return typeof u === "string" && /^https:\/\/[^\s"<>]+$/.test(u) ? u : null; }

  function renderEvidence(host, d) {
    clear(host);
    var ev = d.evidence || {};
    var runs = d.cloud_runs || [];
    var any = false;
    function list(title, items) {
      if (!items || !items.length) return;
      any = true;
      host.appendChild(el("h3", {}, title));
      var ul = el("ul", { "class": "ev" });
      items.forEach(function (it) {
        var li = el("li"), url = safeUrl(it.url);
        if (url) { li.appendChild(el("a", { href: url, rel: "noopener" }, it.label || url)); }
        else { li.appendChild(document.createTextNode(it.label || "")); }
        if (it.note) li.appendChild(document.createTextNode(" \u2013 " + it.note));
        ul.appendChild(li);
      });
      host.appendChild(ul);
    }
    list("CI runs", ev.ci_runs);
    list("Cloud runs", ev.cloud_run_links);
    if (ev.tests && typeof ev.tests === "object") {
      any = true;
      host.appendChild(el("h3", {}, "Test counts (as recorded by the owner)"));
      var ul = el("ul", { "class": "ev" });
      Object.keys(ev.tests).forEach(function (k) { ul.appendChild(el("li", {}, k + ": " + ev.tests[k])); });
      host.appendChild(ul);
    }
    if (runs.length) {
      any = true;
      var spend = runs.reduce(function (s, r) { return s + (parseFloat(r.estimated_usd) || 0); }, 0);
      host.appendChild(el("h3", {}, "Cloud spend"));
      table(host.appendChild(el("div", { "class": "tablewrap" })), "Estimated, from docs/cloud_runs.csv; total " + spend.toFixed(2) + " USD",
        [{ label: "date", get: function (r) { return r.date; } }, { label: "job", get: function (r) { return r.job; } },
         { label: "state", get: function (r) { return r.state; } }, { label: "estimated USD", get: function (r) { return r.estimated_usd; } }], runs);
    }
    if (!any) host.appendChild(el("p", { "class": "hint" }, "No evidence links recorded yet. Cloud runs: none recorded."));
  }

  function render(d) {
    byId("content").hidden = false;
    var brands = d.brands || [], cls = brandClass(brands);
    byId("data-note").textContent = "Data: synthetic (Faker), generated by the pipeline's final run on " + d.generated_at;
    byId("footer-sha").textContent = d.git_sha ? "Run commit: " + d.git_sha : "";
    var k = d.kpis, kp = byId("kpis");
    var rate = k.bronze_events > 0 ? k.dlq_events / k.bronze_events : null;
    kpi(kp, fmt(k.bronze_events), "events in Bronze");
    kpi(kp, fmt(k.silver_accepted), "Silver accepted");
    kpi(kp, pct(rate), "DLQ rate (all brands)");
    kpi(kp, fmt(k.reconcile_mismatches) + " / " + fmt(k.reconcile_checks), "reconcile mismatches / checks", k.reconcile_mismatches === 0 ? "ok" : "bad");

    var by = d.layers.by_brand;
    barChart(byId("chart-funnel"), {
      title: "Events per layer and brand", xLabel: "Layer", yLabel: "Events (count)", tick: fmt,
      categories: LAYERS.map(function (l) { return l[1]; }),
      series: by.map(function (b) { return { name: b.brand_id, cls: cls(b.brand_id), values: LAYERS.map(function (l) { return b[l[0]]; }) }; })
    });
    table(byId("table-funnel"), "Events per brand", [
      { label: "brand", get: function (r) { return r.brand_id; } },
      { label: "Bronze", get: function (r) { return fmt(r.bronze); } },
      { label: "DLQ", get: function (r) { return fmt(r.dlq); } },
      { label: "Silver accepted", get: function (r) { return fmt(r.silver_accepted); } },
      { label: "partial sum (unknown terms in)", get: function (r) { return (r.tables_with_unknown_terms || []).join(", ") || "\u2013"; } }
    ], by);

    var rates = d.dlq_rates, sources = [];
    rates.forEach(function (r) { if (sources.indexOf(r.source_table) < 0) sources.push(r.source_table); });
    barChart(byId("chart-dlq"), {
      title: "DLQ rate per brand and source table", xLabel: "Source table", yLabel: "DLQ rate (% of Bronze events)",
      tick: function (v) { return (v * 100).toFixed(v < 0.01 ? 2 : 1) + "%"; },
      categories: sources,
      series: brands.map(function (b) {
        return { name: b, cls: cls(b), values: sources.map(function (s) {
          var m = rates.filter(function (r) { return r.brand_id === b && r.source_table === s; })[0];
          return m ? m.dlq_rate : null; }) };
      })
    });
    table(byId("table-dlq"), "DLQ rate = DLQ / Bronze", [
      { label: "source table", get: function (r) { return r.source_table; } },
      { label: "brand", get: function (r) { return r.brand_id; } },
      { label: "Bronze", get: function (r) { return fmt(r.bronze); } },
      { label: "DLQ", get: function (r) { return fmt(r.dlq); } },
      { label: "DLQ rate", get: function (r) { return pct(r.dlq_rate); } }
    ], rates);

    var rfm = d.rfm_segments;
    if (rfm === null || rfm === undefined) {
      var m = byId("rfm-missing"); m.hidden = false;
      m.textContent = "RFM segments are not available for this snapshot: " + (d.rfm_unavailable_reason || "no reason recorded") + ".";
    } else {
      var segs = SEGMENTS.filter(function (s) { return rfm.some(function (r) { return r.rfm_segment === s; }); });
      rfm.forEach(function (r) { if (segs.indexOf(r.rfm_segment) < 0) segs.push(r.rfm_segment); });
      barChart(byId("chart-rfm"), {
        title: "Customers per RFM segment, stacked by brand", xLabel: "RFM segment", yLabel: "Customers (count)", tick: fmt, stacked: true,
        categories: segs,
        series: brands.map(function (b) {
          return { name: b, cls: cls(b), values: segs.map(function (s) {
            var m = rfm.filter(function (r) { return r.brand_id === b && r.rfm_segment === s; })[0];
            return m ? m.customers : 0; }) };
        })
      });
      table(byId("table-rfm"), "Customers per brand and segment (customers with at least one valid order)", [
        { label: "brand", get: function (r) { return r.brand_id; } },
        { label: "segment", get: function (r) { return r.rfm_segment; } },
        { label: "customers", get: function (r) { return fmt(r.customers); } }
      ], rfm);
    }

    table(byId("table-rec"), "Reconcile identity per table and brand", [
      { label: "table", get: function (r) { return r.source_table; } },
      { label: "brand", get: function (r) { return r.brand_id; } },
      { label: "Bronze", get: function (r) { return fmt(r.bronze); } },
      { label: "accepted", get: function (r) { return fmt(r.silver_accepted); } },
      { label: "DLQ", get: function (r) { return fmt(r.dlq); } },
      { label: "duplicates", get: function (r) { return fmt(r.duplicates_removed); } },
      { label: "stale", get: function (r) { return fmt(r.stale_cdc_noop); } },
      { label: "late", get: function (r) { return fmt(r.late_beyond_window); } },
      { label: "delta", get: function (r) { return fmt(r.identity_delta); } },
      { label: "status", get: function (r) { return r.status; }, cls: function (r) { return "status-" + r.status.replace("/", ""); } }
    ], d.reconcile);

    renderEvidence(byId("evidence"), d);
  }

  function load(url) {
    return fetch(url, { cache: "no-cache" }).then(function (r) {
      if (!r.ok) throw new Error(String(r.status));
      return r.json();
    });
  }

  function showEmpty() { byId("empty").hidden = false; }

  load("data/showcase.json").then(function (d) {
    if (d && d.sample === true) byId("sample-banner").hidden = false;
    render(d);
  }, function () {
    // Local preview only: the sample is never deployed (pages.yml removes it).
    load("data/showcase.sample.json").then(function (d) {
      if (d && d.sample === true) { byId("sample-banner").hidden = false; render(d); } else { showEmpty(); }
    }, showEmpty);
  });
})();
