(function () {
  'use strict';

  var vehicles = vpsAjax.vehicles;
  var i18n     = vpsAjax.i18n;

  var elMarca    = document.getElementById('vps-marca');
  var elModello  = document.getElementById('vps-modello');
  var elAnno     = document.getElementById('vps-anno');
  var elBtn      = document.getElementById('vps-search-btn');
  var elResults  = document.getElementById('vps-results');

  if (!elMarca || !elModello || !elAnno || !elBtn || !elResults) return;

  /* ── Popola marche (ordinate alfabeticamente) ──────────── */
  var marche = Object.keys(vehicles).sort(function (a, b) {
    return a.localeCompare(b, 'it');
  });

  marche.forEach(function (m) {
    var opt = document.createElement('option');
    opt.value = m;
    opt.textContent = m;
    elMarca.appendChild(opt);
  });

  /* ── Cambio marca → popola modelli ─────────────────────── */
  elMarca.addEventListener('change', function () {
    resetSelect(elModello, i18n.selectModello);
    resetSelect(elAnno, i18n.selectAnno);
    elBtn.disabled = true;
    elResults.style.display = 'none';

    var marca = this.value;
    if (!marca || !vehicles[marca]) {
      elModello.disabled = true;
      elAnno.disabled = true;
      return;
    }

    var modelli = Object.keys(vehicles[marca]).sort(function (a, b) {
      return a.localeCompare(b, 'it');
    });

    modelli.forEach(function (m) {
      var opt = document.createElement('option');
      opt.value = m;
      opt.textContent = m;
      elModello.appendChild(opt);
    });

    elModello.disabled = false;
  });

  /* ── Cambio modello → popola anni ──────────────────────── */
  elModello.addEventListener('change', function () {
    resetSelect(elAnno, i18n.selectAnno);
    elBtn.disabled = true;
    elResults.style.display = 'none';

    var marca   = elMarca.value;
    var modello = this.value;
    if (!marca || !modello || !vehicles[marca] || !vehicles[marca][modello]) {
      elAnno.disabled = true;
      return;
    }

    var anni = vehicles[marca][modello]; // già ordinati dal più recente
    anni.forEach(function (a) {
      var opt = document.createElement('option');
      opt.value = a;
      opt.textContent = a;
      elAnno.appendChild(opt);
    });

    elAnno.disabled = false;
  });

  /* ── Cambio anno → abilita bottone ─────────────────────── */
  elAnno.addEventListener('change', function () {
    elBtn.disabled = !this.value;
    elResults.style.display = 'none';
  });

  /* ── Click ricerca ─────────────────────────────────────── */
  elBtn.addEventListener('click', function () {
    var marca   = elMarca.value;
    var modello = elModello.value;
    var anno    = elAnno.value;

    if (!marca || !modello || !anno) return;

    elBtn.disabled = true;
    elBtn.textContent = i18n.searching;
    elResults.style.display = 'none';

    var body = new FormData();
    body.append('action', 'vps_search');
    body.append('nonce', vpsAjax.nonce);
    body.append('marca', marca);
    body.append('modello', modello);
    body.append('anno', anno);

    fetch(vpsAjax.ajaxUrl, {
      method: 'POST',
      credentials: 'same-origin',
      body: body,
    })
      .then(function (res) { return res.json(); })
      .then(function (json) {
        elBtn.disabled = false;
        elBtn.textContent = i18n.search;

        if (!json.success || !json.data || json.data.found === 0) {
          renderNoResults();
          return;
        }

        renderProducts(json.data.products);
      })
      .catch(function () {
        elBtn.disabled = false;
        elBtn.textContent = i18n.search;
        renderNoResults();
      });
  });

  /* ── Render: nessun risultato ───────────────────────────── */
  function renderNoResults() {
    elResults.innerHTML =
      '<div class="vps-no-results">' +
        '<p>' + i18n.noResults + '</p>' +
      '</div>';
    elResults.style.display = 'block';
  }

  /* ── Render: lista prodotti ────────────────────────────── */
  function renderProducts(products) {
    var html = '<h4 class="vps-results-title">' + i18n.resultsTitle +
               ' (' + products.length + ')</h4>';
    html += '<div class="vps-products-grid">';

    products.forEach(function (p) {
      html +=
        '<a href="' + p.permalink + '" class="vps-product-card">' +
          '<div class="vps-product-img">' +
            '<img src="' + p.image + '" alt="' + escHtml(p.name) + '" loading="lazy">' +
          '</div>' +
          '<div class="vps-product-info">' +
            '<h5 class="vps-product-name">' + escHtml(p.name) + '</h5>' +
            (p.sku ? '<span class="vps-product-sku">SKU: ' + escHtml(p.sku) + '</span>' : '') +
            '<span class="vps-product-price">' + p.price + '</span>' +
          '</div>' +
        '</a>';
    });

    html += '</div>';
    elResults.innerHTML = html;
    elResults.style.display = 'block';
  }

  /* ── Utils ──────────────────────────────────────────────── */
  function resetSelect(el, placeholder) {
    el.innerHTML = '';
    var opt = document.createElement('option');
    opt.value = '';
    opt.textContent = placeholder;
    el.appendChild(opt);
  }

  function escHtml(str) {
    var div = document.createElement('div');
    div.appendChild(document.createTextNode(str));
    return div.innerHTML;
  }
})();
