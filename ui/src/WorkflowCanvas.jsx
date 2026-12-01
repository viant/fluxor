import React, {useEffect, useRef} from 'react';
import {width, height} from './graph.js';

function drawLines(canvas, doc, points, w, h) {
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const ratio = Math.min(window.devicePixelRatio || 1, 2);
  canvas.width = w * ratio;
  canvas.height = h * ratio;
  ctx.scale(ratio, ratio);
  ctx.strokeStyle = ctx.fillStyle = getComputedStyle(canvas).color;
  ctx.lineWidth = 1.5;
  ctx.font = '12px system-ui';
  for (const [id, step] of Object.entries(doc.steps)) {
    const a = points.get(id);
    for (const [label, edge] of Object.entries(step.transitions || {})) {
      const b = points.get(edge?.to);
      if (!b) continue;
      const x = a.x + width, y = a.y + height / 2;
      const endX = b.x - 3, endY = b.y + height / 2;
      ctx.beginPath();
      ctx.moveTo(x, y);
      if (endX <= x) {
        const bottom = Math.max(a.y, b.y) + height + 18;
        ctx.bezierCurveTo(x + 28, y, x + 28, bottom, x, bottom);
        ctx.lineTo(endX - 15, bottom);
        ctx.bezierCurveTo(endX - 36, bottom, endX - 36, endY, endX, endY);
        ctx.fillText(label, Math.min(x, endX) + 8, bottom - 4);
      } else {
        const middle = (x + endX) / 2;
        ctx.bezierCurveTo(middle, y, middle, endY, endX, endY);
        ctx.fillText(label, x + 4, (y + endY) / 2 - 6, Math.max(24, endX - x - 8));
      }
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(endX, endY);
      ctx.lineTo(endX - 7, endY - 4);
      ctx.lineTo(endX - 7, endY + 4);
      ctx.fill();
    }
  }
}

export default function WorkflowCanvas({doc, points, selected, onSelect, onMove, readOnly}) {
  const surface = useRef(null);
  const drag = useRef(null);
  const nodes = [...points.values()];
  const w = Math.max(480, ...nodes.map(p => p.x + width + 40));
  const h = Math.max(240, ...nodes.map(p => p.y + height + 46));
  useEffect(() => { drawLines(surface.current, doc, points, w, h); }, [doc, points, w, h]);
  return <div className="fluxor-scroll" aria-label="Workflow diagram">
    <div className="fluxor-map" style={{width: w, height: h}}>
      <canvas ref={surface} aria-hidden="true" style={{width: w, height: h}}/>
      {Object.entries(doc.steps).map(([id, step]) => {
        const pos = points.get(id);
        return <button key={id} type="button" aria-label={'Select step ' + id} aria-pressed={selected === id}
          className="fluxor-node" style={{left: pos.x, top: pos.y, width, height}}
          onClick={() => onSelect(id)}
          onPointerDown={event => {
            onSelect(id);
            if (readOnly || event.button !== 0) return;
            drag.current = {id, startX: event.clientX, startY: event.clientY, pos};
            event.currentTarget.setPointerCapture(event.pointerId);
          }}
          onPointerUp={event => {
            const from = drag.current;
            drag.current = null;
            if (!from || from.id !== id || readOnly) return;
            const dx = event.clientX - from.startX, dy = event.clientY - from.startY;
            if (Math.abs(dx) + Math.abs(dy) > 4) onMove(id, from.pos.x + dx, from.pos.y + dy);
          }}
          onPointerCancel={() => {drag.current = null;}}
          onKeyDown={event => {
            const delta = {ArrowLeft: [-16, 0], ArrowRight: [16, 0], ArrowUp: [0, -16], ArrowDown: [0, 16]}[event.key];
            if (readOnly || !event.altKey || !delta) return;
            event.preventDefault();
            onMove(id, pos.x + delta[0], pos.y + delta[1]);
          }}>
          <small>{id === doc.start ? 'Start · ' : ''}{doc.tasks[step.task]?.kind || 'Unassigned'}</small>
          <strong>{id}</strong>
        </button>;
      })}
    </div>
  </div>;
}
