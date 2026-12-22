// Tests de docs/app.js: los datos externos (Excel municipal, apiempresas.es)
// se pintan con innerHTML, así que nunca deben llegar como HTML ejecutable.
//
// Ejecutar: node --test tests/test_frontend_xss.mjs   (sin dependencias)
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const APP = fs.readFileSync(new URL('../docs/app.js', import.meta.url), 'utf8');
const HOSTIL = '"><img src=x onerror=alert(1)>';

// Carga app.js con un DOM mínimo que solo guarda el innerHTML de cada elemento
function cargarApp() {
    const elementos = {};
    const document = {
        addEventListener() {},
        querySelectorAll: () => [],
        getElementById: id => (elementos[id] ??= { innerHTML: '' }),
    };
    const ctx = vm.createContext({ document, lucide: { createIcons() {} }, Intl });
    ctx.window = ctx;
    vm.runInContext(APP, ctx);
    return {
        html: id => elementos[id].innerHTML,
        ejecutar: (codigo, datos) => { ctx.datos = datos; return vm.runInContext(codigo, ctx); },
    };
}

const contrato = extra => ({
    fecha_adjudicacion: '2026-01-15T00:00:00', adjudicatario: 'EMPRESA SL', cif: 'B12345674', tipo_entidad: 'SL',
    objeto: 'Taller', area: 'Cultura', importe: 100, tipo_contrato_limpio: 'Servicio', expediente: '1/26', ...extra,
});
const contratista = extra => ({
    cif: 'B12345674', nombre: 'EMPRESA SL', direccion: 'CALLE 1', tipo_entidad: 'SL', sector: 'Comercio',
    fecha_constitucion: '1998', total_importe: 100, num_contratos: 1, contratos: [contrato()], ...extra,
});

function pintarContratos(app, c) {
    app.ejecutar('filteredContracts = datos; renderTable();', [c]);
    return app.html('contractsBody');
}
function pintarContratistas(app, c) {
    app.ejecutar('filteredContractors = datos; renderContractors();', [c]);
    return app.html('contractorsList');
}

for (const campo of ['objeto', 'adjudicatario', 'adjudicatario_unificado', 'cif', 'area', 'tipo_entidad', 'tipo_contrato_limpio']) {
    test(`tabla de contratos: escapa ${campo}`, () => {
        assert.doesNotMatch(pintarContratos(cargarApp(), contrato({ [campo]: HOSTIL })), /<img/i);
    });
}

for (const campo of ['cif', 'nombre', 'direccion', 'tipo_entidad', 'sector', 'fecha_constitucion']) {
    test(`tarjeta de contratista: escapa ${campo}`, () => {
        assert.doesNotMatch(pintarContratistas(cargarApp(), contratista({ [campo]: HOSTIL })), /<img/i);
    });
}

for (const campo of ['objeto', 'area', 'tipo_contrato_limpio', 'expediente']) {
    test(`mini-tabla de contratista: escapa ${campo}`, () => {
        const html = pintarContratistas(cargarApp(), contratista({ contratos: [contrato({ [campo]: HOSTIL })] }));
        assert.doesNotMatch(html, /<img/i);
    });
}

test('el CIF nunca se interpola dentro del JavaScript de un onclick', () => {
    // Escapar no basta aquí: el navegador decodifica &#39; antes de ejecutar el atributo
    const html = pintarContratistas(cargarApp(), contratista({ cif: "X');alert(1);//" }));
    for (const [, js] of html.matchAll(/onclick="([^"]*)"/g)) assert.doesNotMatch(js, /alert/);
});

test('el texto normal se sigue viendo igual', () => {
    const html = pintarContratos(cargarApp(), contrato({ objeto: 'Obras & reformas "La Cala"' }));
    assert.match(html, /Obras &amp; reformas &quot;La Cala&quot;/);
});
