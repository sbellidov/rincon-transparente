"""
Tests de enrich_data.py: un fallo de la API nunca debe quedar en la caché
como si la empresa no existiera.
"""
import json

import pytest
import requests

import enrich_data


class RespuestaFalsa:
    def __init__(self, status_code, data=None):
        self.status_code = status_code
        self._data = data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f'{self.status_code} Error')

    def json(self):
        return {'data': self._data}


@pytest.fixture
def api(tmp_path, monkeypatch):
    """Sustituye la red por respuestas por CIF y aísla caché y resumen.

    Devuelve una función: api({cif: respuesta | excepción}, cache={}) → (caché final, CIFs pedidos).
    """
    monkeypatch.setenv('APIEMPRESAS_KEY', 'clave-de-prueba')
    monkeypatch.setattr(enrich_data, 'CACHE_PATH', tmp_path / 'cache.json')
    monkeypatch.setattr(enrich_data, 'SUMMARY_PATH', tmp_path / 'summary.json')
    monkeypatch.setattr(enrich_data.time, 'sleep', lambda s: None)

    def ejecutar(respuestas, cache=None):
        pedidos = []

        def get(url, params, headers, timeout):
            pedidos.append(params['cif'])
            r = respuestas[params['cif']]
            if isinstance(r, Exception):
                raise r
            return r

        monkeypatch.setattr(enrich_data.requests, 'get', get)
        resumen = [{'cif': c, 'nombre': c, 'tipo_entidad': 'SL', 'total_importe': 100 - i}
                   for i, c in enumerate(respuestas)]
        enrich_data.SUMMARY_PATH.write_text(json.dumps(resumen))
        enrich_data.CACHE_PATH.write_text(json.dumps(cache or {}))
        enrich_data.enrich()
        return json.loads(enrich_data.CACHE_PATH.read_text()), pedidos

    return ejecutar


class TestEnrich:

    def test_empresa_encontrada_se_cachea(self, api):
        cache, _ = api({'B1': RespuestaFalsa(200, {'name': 'EMPRESA UNO SL', 'status': 'ACTIVA'})})
        assert cache['B1']['nombre_api'] == 'EMPRESA UNO SL'

    def test_404_se_cachea_como_no_encontrada(self, api):
        cache, _ = api({'B1': RespuestaFalsa(404)})
        assert cache == {'B1': None}

    def test_429_no_se_cachea_y_detiene_la_ejecucion_sin_reintentos(self, api):
        """Reintentar con la cuota agotada solo consume más cuota."""
        cache, pedidos = api({'B1': RespuestaFalsa(429), 'B2': RespuestaFalsa(200, {'name': 'DOS'})})
        assert cache == {}
        assert pedidos == ['B1']

    def test_401_no_se_cachea_y_detiene_la_ejecucion(self, api):
        cache, pedidos = api({'B1': RespuestaFalsa(401), 'B2': RespuestaFalsa(200, {'name': 'DOS'})})
        assert cache == {}
        assert pedidos == ['B1']

    def test_error_de_red_no_se_cachea_y_sigue_con_la_siguiente(self, api):
        cache, _ = api({'B1': requests.ConnectionError('sin red'),
                        'B2': RespuestaFalsa(200, {'name': 'DOS'})})
        assert list(cache) == ['B2']

    def test_conserva_lo_ya_obtenido_si_la_cuota_se_agota_a_mitad(self, api):
        cache, _ = api({'B1': RespuestaFalsa(200, {'name': 'UNO'}), 'B2': RespuestaFalsa(429)},
                       cache={'B0': None})
        assert set(cache) == {'B0', 'B1'}
