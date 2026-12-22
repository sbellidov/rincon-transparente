#!/usr/bin/env python3
"""
publish_data.py — Publica los JSONs del ETL en docs/data/ con datos de autónomos enmascarados.

Sustituye el `cp data/processed/*.json docs/data/` del pipeline.
Los datos completos se conservan intactos en data/processed/ (nunca se publican).

Reglas de enmascaramiento (solo para tipo_entidad == 'Autónomo'):
  - direccion: primeros 15 caracteres + '***************' (15 asteriscos)
              Si el valor es None, vacío o 'No disponible', se deja como está.
  - cif/nif:  se sustituyen las posiciones 3ª, 4ª, 5ª y 6ª (base-1) por '****'
              Ejemplo: '12345678A' → '12****78A'

Además, y sea cual sea el tipo_entidad, todo NIF/NIE de persona física que aparezca
dentro de un texto (adjudicatario, objeto…) se enmascara antes de escribir el fichero.
"""
import json
import os
import re
from datetime import datetime
from pathlib import Path

from process_data import validate_spanish_id

PROCESSED_DIR = Path('data/processed')
PUBLIC_DIR    = Path('docs/data')

# Ficheros sin campos personales propios: solo se enmascaran NIF incrustados en textos
COPY_AS_IS = [
    'analysis.json',
    'audit_summary.json',
    'dim_areas.json',
    'dim_types.json',
]


def mask_nif(nif: str) -> str:
    """Enmascara las posiciones 3-6 (base-1) del NIF/CIF."""
    if not nif or len(nif) < 3:
        return nif
    end = min(6, len(nif))
    return nif[:2] + '*' * (end - 2) + nif[6:]


# DNI (7-8 cifras, con o sin puntos) o NIE seguido de su letra de control
RE_NIF_EN_TEXTO = re.compile(
    r'(?<![A-Z0-9*])(\d{1,2}\.?\d{3}\.?\d{3}|[XYZ][ .\-]?\d{7})[ .\-]{0,2}([A-Z])(?![A-Z0-9])',
    re.IGNORECASE,
)


def mask_nifs_in_text(text):
    """Enmascara los NIF/NIE válidos de persona física incrustados en un texto libre."""
    if not text:
        return text

    def _mask(m):
        nif = re.sub(r'[^A-Z0-9]', '', (m.group(1) + m.group(2)).upper()).zfill(9)
        return mask_nif(nif) if validate_spanish_id(nif)[0] else m.group(0)

    return RE_NIF_EN_TEXTO.sub(_mask, text)


def mask_nifs(data):
    """Aplica mask_nifs_in_text a todos los textos (y claves) de una estructura JSON."""
    if isinstance(data, str):
        return mask_nifs_in_text(data)
    if isinstance(data, list):
        return [mask_nifs(v) for v in data]
    if isinstance(data, dict):
        return {mask_nifs(k): mask_nifs(v) for k, v in data.items()}
    return data


def mask_direccion(direccion) -> str:
    """Devuelve los 15 primeros caracteres + 15 asteriscos."""
    if not direccion or direccion == 'No disponible':
        return direccion or 'No disponible'
    return direccion[:15] + '*' * 15


def mask_record(record: dict) -> dict:
    """Aplica enmascaramiento a un registro si es autónomo."""
    if record.get('tipo_entidad') != 'Autónomo':
        return record
    masked = dict(record)
    if masked.get('cif'):
        masked['cif'] = mask_nif(masked['cif'])
    if 'direccion' in masked:
        masked['direccion'] = mask_direccion(masked.get('direccion'))
    return masked


def load_json(path: Path):
    with open(path, encoding='utf-8') as f:
        return json.load(f)


def save_json(path: Path, data):
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)


def save_public(fname: str, data):
    """Única vía de escritura a docs/data/: garantiza que no sale ningún NIF en claro."""
    save_json(PUBLIC_DIR / fname, mask_nifs(data))


ENRICHED_CACHE = Path('data/enriched/companies_cache.json')
SITEMAP_PATH   = Path('docs/sitemap.xml')
SOCIAL_PATH    = Path('docs/social-preview.png')
FONTS_DIR      = Path('scripts/assets/fonts')
FONT_BOLD      = FONTS_DIR / 'Inter-Bold.ttf'
FONT_REGULAR   = FONTS_DIR / 'Inter-Regular.ttf'
SITEMAP_TEMPLATE = """\
<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url>
    <loc>https://rincontransparente.com/</loc>
    <lastmod>{lastmod}</lastmod>
    <changefreq>weekly</changefreq>
    <priority>1.0</priority>
  </url>
</urlset>
"""


def _generate_social_preview(analysis_path: Path) -> None:
    """Genera docs/social-preview.png (1200×630) con KPIs reales y fuente Inter."""
    try:
        from PIL import Image, ImageDraw, ImageFont
    except ImportError:
        print('  social-preview.png  omitido (Pillow no disponible)')
        return

    # ── Datos ───────────────────────────────────────────────────────────
    total_contracts = 0
    total_amount    = 0.0
    year_min        = ''
    year_max        = ''
    last_updated    = ''

    if analysis_path.exists():
        try:
            data         = load_json(analysis_path)
            summary      = data.get('summary', {})
            total_contracts = summary.get('total_contracts', 0)
            total_amount    = summary.get('total_amount', 0.0)
            last_updated    = summary.get('last_updated', '')
            by_year = data.get('by_year', {})
            years   = sorted(int(k) for k in by_year.keys() if k.isdigit())
            if years:
                year_min = str(years[0])
                year_max = str(years[-1])
        except (KeyError, ValueError):
            pass

    def fmt_amount(val):
        if val >= 1_000_000:
            return f'{val / 1_000_000:.1f} M€'
        return f'{val / 1_000:.0f} K€'

    kpis = [
        (f'{total_contracts:,}'.replace(',', '.'), 'contratos'),
        (fmt_amount(total_amount),                  'invertidos'),
        (f'{year_min}–{year_max}' if year_min else '—', 'cobertura'),
    ]

    # ── Lienzo ──────────────────────────────────────────────────────────
    W, H   = 1200, 630
    BG     = '#0f172a'
    BLUE   = '#2563eb'
    WHITE  = '#f1f5f9'
    MUTED  = '#94a3b8'
    SUBTLE = '#334155'

    img  = Image.new('RGB', (W, H), BG)
    draw = ImageDraw.Draw(img)

    # Barra lateral azul
    draw.rectangle([0, 0, 8, H], fill=BLUE)

    # Franja inferior decorativa
    draw.rectangle([0, H - 64, W, H], fill='#0a101e')

    # ── Fuentes ─────────────────────────────────────────────────────────
    def font(path, size):
        try:
            return ImageFont.truetype(str(path), size)
        except Exception:
            return ImageFont.load_default()

    f_title    = font(FONT_BOLD,    72)
    f_subtitle = font(FONT_REGULAR, 32)
    f_kpi_val  = font(FONT_BOLD,    54)
    f_kpi_lbl  = font(FONT_REGULAR, 26)
    f_url      = font(FONT_REGULAR, 28)
    f_updated  = font(FONT_REGULAR, 24)

    # ── Lupa (icono) ────────────────────────────────────────────────────
    cx, cy, r, lw = 88, 118, 38, 7
    draw.ellipse([cx-r, cy-r, cx+r, cy+r], outline=BLUE, width=lw)
    draw.line([cx + int(r*.7), cy + int(r*.7),
               cx + int(r*1.5), cy + int(r*1.5)], fill=BLUE, width=lw)

    # ── Textos principales ───────────────────────────────────────────────
    draw.text((148, 72),  'Rincón Transparente', font=f_title, fill=WHITE)
    draw.text((148, 160), 'Contratos menores · Ayuntamiento de Rincón de la Victoria',
              font=f_subtitle, fill=MUTED)

    # Separador
    draw.rectangle([148, 218, 700, 221], fill=SUBTLE)

    # ── KPIs ─────────────────────────────────────────────────────────────
    kpi_y_val = 258
    kpi_y_lbl = 322
    col_x     = [148, 460, 760]

    for i, (val, lbl) in enumerate(kpis):
        x = col_x[i]
        draw.text((x, kpi_y_val), val, font=f_kpi_val, fill=BLUE)
        draw.text((x, kpi_y_lbl), lbl, font=f_kpi_lbl, fill=MUTED)

    # ── URL y última actualización ───────────────────────────────────────
    draw.text((148, H - 48), 'rincontransparente.com', font=f_url, fill=MUTED, anchor='lm')
    if last_updated:
        draw.text((W - 48, H - 48), f'Datos a {last_updated}',
                  font=f_updated, fill=SUBTLE, anchor='rm')

    img.save(str(SOCIAL_PATH), 'PNG', optimize=True)
    import os
    print(f'  social-preview.png  ({os.path.getsize(SOCIAL_PATH):,} bytes)')


def _update_sitemap(analysis_path: Path) -> None:
    """Regenera docs/sitemap.xml con el lastmod del último dato publicado."""
    lastmod = None
    if analysis_path.exists():
        try:
            data = load_json(analysis_path)
            raw = data.get('summary', {}).get('last_updated', '')
            # Formato origen: dd/mm/yyyy → W3C: yyyy-mm-dd
            lastmod = datetime.strptime(raw, '%d/%m/%Y').strftime('%Y-%m-%d')
        except (ValueError, KeyError):
            pass

    if not lastmod:
        lastmod = datetime.utcnow().strftime('%Y-%m-%d')

    SITEMAP_PATH.write_text(SITEMAP_TEMPLATE.format(lastmod=lastmod), encoding='utf-8')
    print(f'  sitemap.xml  lastmod={lastmod}')


def publish():
    PUBLIC_DIR.mkdir(parents=True, exist_ok=True)

    # --- Sin campos personales propios ---
    for fname in COPY_AS_IS:
        src = PROCESSED_DIR / fname
        if src.exists():
            save_public(fname, load_json(src))
            print(f'  copiado  {fname}')
        else:
            print(f'  omitido  {fname} (no existe)')

    # --- contracts.json: enmascarar cif de autónomos ---
    # Tiene tipo_entidad por registro, no tiene direccion.
    src = PROCESSED_DIR / 'contracts.json'
    if src.exists():
        data = load_json(src)
        masked = []
        for row in data:
            r = dict(row)
            if r.get('tipo_entidad') == 'Autónomo' and r.get('cif'):
                r['cif'] = mask_nif(r['cif'])
            masked.append(r)
        save_public('contracts.json', masked)
        print(f'  enmascarado  contracts.json')

    # --- contractors_summary.json: enmascarar + fusionar datos enriquecidos ---
    src = PROCESSED_DIR / 'contractors_summary.json'
    if src.exists():
        data   = load_json(src)
        cache  = load_json(ENRICHED_CACHE) if ENRICHED_CACHE.exists() else {}
        masked = []
        for c in data:
            row = mask_record(c)
            enriched = cache.get(row.get('cif') or '')
            if enriched:
                # Año de constitución (solo el año, e.g. "1998")
                founded = enriched.get('founded') or ''
                _label = enriched.get('cnae_2025_label') or enriched.get('cnae_label') or ''
                row['sector']            = (_label[0].upper() + _label[1:].lower()) if _label else None
                row['sector_cnae']       = enriched.get('cnae')
                row['fecha_constitucion'] = founded[:4] if founded else None
                row['estado_registral']  = enriched.get('status')
                nombre_api = enriched.get('nombre_api')
                if nombre_api:
                    row['nombre'] = nombre_api
            masked.append(row)
        save_public('contractors_summary.json', masked)
        print(f'  enmascarado+enriquecido  contractors_summary.json')

    # --- dim_contractors.json: enmascarar cif y direccion de autónomos ---
    src = PROCESSED_DIR / 'dim_contractors.json'
    if src.exists():
        data = load_json(src)
        masked = [mask_record(c) for c in data]
        save_public('dim_contractors.json', masked)
        print(f'  enmascarado  dim_contractors.json')

    # --- fact_contracts.json: enmascarar cif usando lookup desde dim_contractors ---
    # fact_contracts no tiene tipo_entidad, hay que cruzar con dim_contractors.
    dim_src = PROCESSED_DIR / 'dim_contractors.json'
    fact_src = PROCESSED_DIR / 'fact_contracts.json'
    if fact_src.exists():
        autonomo_cifs: set[str] = set()
        if dim_src.exists():
            dim_data = load_json(dim_src)
            autonomo_cifs = {
                c['cif'] for c in dim_data
                if c.get('tipo_entidad') == 'Autónomo' and c.get('cif')
            }
        data = load_json(fact_src)
        masked = []
        for row in data:
            r = dict(row)
            if r.get('cif') in autonomo_cifs:
                r['cif'] = mask_nif(r['cif'])
            masked.append(r)
        save_public('fact_contracts.json', masked)
        print(f'  enmascarado  fact_contracts.json')

    # --- social-preview.png: imagen OG con KPIs reales ---
    _generate_social_preview(PROCESSED_DIR / 'analysis.json')

    # --- sitemap.xml: actualizar lastmod con la fecha del último dato ---
    _update_sitemap(PROCESSED_DIR / 'analysis.json')

    print('\nPublicación completada. Datos completos conservados en data/processed/')


if __name__ == '__main__':
    publish()
