"""
Tests de publish_data.py: ningún NIF de persona física puede llegar en claro
a docs/data/, venga en el campo que venga.

Los NIF de estos tests son sintéticos (letra de control correcta, sin titular conocido).
"""
import json

import pytest

import publish_data


@pytest.fixture
def entorno(tmp_path, monkeypatch):
    """Directorios processed/ y docs/data/ aislados, sin tocar los del repo."""
    processed = tmp_path / 'processed'
    public = tmp_path / 'public'
    processed.mkdir()
    monkeypatch.setattr(publish_data, 'PROCESSED_DIR', processed)
    monkeypatch.setattr(publish_data, 'PUBLIC_DIR', public)
    monkeypatch.setattr(publish_data, 'ENRICHED_CACHE', tmp_path / 'cache.json')
    monkeypatch.setattr(publish_data, 'SITEMAP_PATH', tmp_path / 'sitemap.xml')
    monkeypatch.setattr(publish_data, 'SOCIAL_PATH', tmp_path / 'social.png')
    return processed, public


def _publicar(entorno, nombre, registros):
    processed, public = entorno
    (processed / nombre).write_text(json.dumps(registros), encoding='utf-8')
    publish_data.publish()
    return json.loads((public / nombre).read_text(encoding='utf-8'))


class TestMaskNifsInText:

    @pytest.mark.parametrize('texto, esperado', [
        ('ANA EJEMPLO. NIF 12345678Z', 'ANA EJEMPLO. NIF 12****78Z'),
        ('ANA EJEMPLO. NIF 12345678-Z.AVDA DEL MAR 1', 'ANA EJEMPLO. NIF 12****78Z.AVDA DEL MAR 1'),
        ('ANA EJEMPLO. 12.345.678-Z', 'ANA EJEMPLO. 12****78Z'),
        ('JOHN EXAMPLE X1234567L', 'JOHN EXAMPLE X1****67L'),
        ('ANA EJEMPLO. NIF 1234567L', 'ANA EJEMPLO. NIF 01****67L'),   # DNI de 7 cifras, sin el cero inicial
    ])
    def test_enmascara_nif_de_persona_fisica(self, texto, esperado):
        assert publish_data.mask_nifs_in_text(texto) == esperado

    @pytest.mark.parametrize('texto', [
        'EMPRESA SL. CIF B12345674',           # persona jurídica: dato público
        'Suministro ref. 12345678A',           # letra de control incorrecta
        'Expediente 12345678/22',
        'CALLE MAYOR, 12. 29730 RINCON',
        '',
        None,
    ])
    def test_no_altera_lo_que_no_es_nif_personal(self, texto):
        assert publish_data.mask_nifs_in_text(texto) == texto


class TestPublish:

    def test_contracts_enmascara_nif_incrustado_en_adjudicatario(self, entorno):
        publicado = _publicar(entorno, 'contracts.json', [{
            'cif': None, 'tipo_entidad': 'Desconocido',
            'adjudicatario': 'ANA EJEMPLO. NIF 12345678-Z.AVDA DEL MAR 1', 'objeto': 'Taller',
        }])
        assert publicado[0]['adjudicatario'] == 'ANA EJEMPLO. NIF 12****78Z.AVDA DEL MAR 1'

    def test_contractors_summary_enmascara_contratos_anidados(self, entorno):
        publicado = _publicar(entorno, 'contractors_summary.json', [{
            'cif': 'B12345674', 'tipo_entidad': 'SL', 'nombre': 'EMPRESA SL', 'direccion': 'CALLE 1',
            'contratos': [{'objeto': 'Taller impartido por 12345678Z', 'importe': 10.5}],
        }])
        assert publicado[0]['contratos'] == [{'objeto': 'Taller impartido por 12****78Z', 'importe': 10.5}]

    def test_ficheros_de_copia_directa_tambien_se_enmascaran(self, entorno):
        """analysis.json lleva nombres de adjudicatario como claves (top_adjudicatarios)."""
        publicado = _publicar(entorno, 'analysis.json', {
            'summary': {}, 'top_adjudicatarios': {'ANA EJEMPLO. NIF 12345678Z': {'sum': 1.0}},
        })
        assert publicado['top_adjudicatarios'] == {'ANA EJEMPLO. NIF 12****78Z': {'sum': 1.0}}

    def test_no_altera_el_cif_de_una_empresa(self, entorno):
        publicado = _publicar(entorno, 'fact_contracts.json', [{'cif': 'B12345674', 'objeto': 'Obra'}])
        assert publicado == [{'cif': 'B12345674', 'objeto': 'Obra'}]
