"""Gera o app SMO (pasta docs/... não: raiz do repositório) a partir do SMO do Claude (/home/claude/gestor/index.html).
Uso: python3 build.py   — depois git add/commit/push."""
import json, re, shutil, time, os
from PIL import Image
SRC = '/home/claude/gestor/index.html'
REPO = os.path.dirname(os.path.abspath(__file__))
s = open(SRC, encoding='utf-8').read()
head = ('<link rel="manifest" href="manifest.webmanifest">'
        '<meta name="theme-color" content="#F08A1D">'
        '<meta name="mobile-web-app-capable" content="yes">'
        '<link rel="apple-touch-icon" href="icon-192.png">'
        '<link rel="icon" href="icon-192.png">'
        '<script src="local.js"></script>')
assert s.index('<head>') < 100
s = s.replace('<head>', '<head>' + head, 1)
open(os.path.join(REPO, 'index.html'), 'w', encoding='utf-8').write(s)
shutil.copy(os.path.join(REPO, 'src', 'local.js'), os.path.join(REPO, 'local.js'))
ver = time.strftime('%Y%m%d%H%M%S')
sw = open(os.path.join(REPO, 'src', 'sw.js'), encoding='utf-8').read().replace('__VERSAO__', ver)
open(os.path.join(REPO, 'sw.js'), 'w', encoding='utf-8').write(sw)
shutil.copy('/home/claude/gestor/logo.png', os.path.join(REPO, 'logo.png'))
shutil.copy('/home/claude/gestor/jspdf.umd.min.js', os.path.join(REPO, 'jspdf.umd.min.js'))
for _f in ['three.min.js','ColladaLoader.js','SMO_Exportar3D.rbz']: shutil.copy('/home/claude/gestor/'+_f, os.path.join(REPO, _f))
im = Image.open('/home/claude/gestor/logo.png').convert('RGBA')
for n in (192, 512):
    bg = Image.new('RGBA', (n, n), (255, 255, 255, 255))
    lg = im.resize((int(n * .86), int(n * .86)), Image.LANCZOS)
    bg.alpha_composite(lg, ((n - lg.width) // 2, (n - lg.height) // 2))
    bg.convert('RGB').save(os.path.join(REPO, f'icon-{n}.png'))
man = {"name": "SMO - Sistema de Medição de Obra", "short_name": "SMO", "start_url": "./", "scope": "./",
       "display": "standalone", "orientation": "any", "background_color": "#F6F5F3", "theme_color": "#F08A1D",
       "lang": "pt-BR", "description": "Medição e conferência de obras · Marcenaria Roberto",
       "icons": [{"src": "icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable"},
                 {"src": "icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"}]}
open(os.path.join(REPO, 'manifest.webmanifest'), 'w', encoding='utf-8').write(json.dumps(man, ensure_ascii=False, indent=1))
open(os.path.join(REPO, '.nojekyll'), 'w').write('')
print('ok, versão', ver)
