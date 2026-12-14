import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import './index.css'
import App from './App'


function showStartupError(message: string) {
  let panel = document.getElementById('startup-diagnostic');
  if (!panel) {
    panel = document.createElement('pre');
    panel.id = 'startup-diagnostic';
    panel.style.cssText = 'position:fixed;inset:0;z-index:2147483647;overflow:auto;margin:0;padding:20px;background:#180d0d;color:#ffb4b4;font:14px monospace;white-space:pre-wrap';
    document.body.appendChild(panel);
  }
  panel.textContent += (panel.textContent ? '\\n\\n' : '') + message;
}

window.addEventListener('error', (event) => {
  const target = event.target as HTMLElement | null;
  showStartupError(
    'JAVASCRIPT / RESOURCE ERROR\\n' +
    (event.message || target?.getAttribute?.('src') || target?.getAttribute?.('href') || 'Erro desconhecido') +
    (event.filename ? '\\nFicheiro: ' + event.filename + ':' + event.lineno : '')
  );
}, true);

window.addEventListener('unhandledrejection', (event) => {
  const reason = event.reason;
  showStartupError('UNHANDLED PROMISE REJECTION\\n' +
    (reason?.stack || reason?.message || String(reason)));
});

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
