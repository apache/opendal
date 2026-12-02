/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Direct inline 3D metallic contributor card stage for /community/contributors/<id>:
// - Immediately interactive on page load (no extra click to enter 3D):
//   hover for subtle parallax, drag freely 360 deg, click/tap or Enter/Space to flip 180 deg
// - Shows an instant 2D metallic poster canvas while Three.js + GLB load asynchronously
// - Bounding-envelope scaling guarantees zero corner clipping at any 3D rotation angle
// - Never hijacks vertical page scrolling (no wheel listener; touch-action: pan-y)
// - Gracefully falls back to OpenDAL's original 2D/CSS CardSurface when WebGL is unavailable

import React, { useEffect, useRef, useState } from "react";
import useBaseUrl from "@docusaurus/useBaseUrl";
import CardSurface from "./CardSurface";
import { face, ready as markReady } from "./lib/card";
import { mount as mountLegacyStage } from "./lib/stage";
import { getThemeFinish } from "./lib/card3d-tiers";
import { CARD_W } from "./lib/card3d-mesh";
import {
  blitStaticFront,
  getCachedStaticFront,
  getOrCreateCard3DEngine,
  isWebGLUnavailable,
} from "./lib/card3d-engine";
import {
  drawRackFrontInto,
  exportBothFacesPng,
  loadImageAsset,
} from "./lib/card3d-textures";
import "./card3d-stage.css";

export default function Card3DStage({
  card,
  releases,
  first,
  releaseCount,
  releaseSpan,
  pictures,
  logo,
  describedBy,
  onSaveReady,
}) {
  const glbUrl = useBaseUrl("/models/opendal-card.glb");
  const featherWatermarkUrl = useBaseUrl("/img/apache_feather_watermark.svg");

  const canvasHostRef = useRef(null);
  const posterCanvasRef = useRef(null);
  const fallbackStageRef = useRef(null);
  const fallbackBtnRef = useRef(null);
  const fallbackHintRef = useRef(null);
  const onSaveReadyRef = useRef(onSaveReady);
  onSaveReadyRef.current = onSaveReady;

  const [flipped, setFlipped] = useState(false);
  const [isTouch, setIsTouch] = useState(false);
  const [webglReady, setWebglReady] = useState(false);
  const [fallback2d, setFallback2d] = useState(false);

  // Instant 2D poster paint + live direct-3D WebGL mount
  useEffect(() => {
    if (typeof window === "undefined") return undefined;
    if (isWebGLUnavailable()) {
      setFallback2d(true);
      return undefined;
    }
    if (fallback2d) return undefined;
    setIsTouch(window.matchMedia("(hover: none)").matches);

    const hostEl = canvasHostRef.current;
    if (!hostEl) return undefined;

    let disposed = false;
    let rafId = 0;
    let rendererDom = null;
    let resizeObserver = null;
    let themeObserver = null;
    const listeners = new AbortController();
    const { signal } = listeners;

    // 1. Paint instant poster (reuse exact cached WebGL snapshot from directory if present) & wire Save image
    let posterAssets = null;
    const paintPoster = () => {
      if (disposed || !posterCanvasRef.current) return;
      const finish = getThemeFinish();
      const cachedSnap = getCachedStaticFront(card.id, finish.id, Boolean(card.pic));
      if (cachedSnap) {
        blitStaticFront(posterCanvasRef.current, cachedSnap);
        return;
      }
      if (!posterAssets) return;
      drawRackFrontInto(
        posterCanvasRef.current,
        card,
        finish,
        releaseCount,
        posterAssets,
        1.5
      );
    };
    paintPoster();

    Promise.all([
      loadImageAsset(logo),
      loadImageAsset(featherWatermarkUrl),
      loadImageAsset(card.pic ? pictures + card.pic : ""),
    ]).then(([brandMark, featherWatermark, avatar]) => {
      if (disposed) return;
      posterAssets = { brandMark, featherWatermark, avatar };
      paintPoster();
      if (HTMLCanvasElement.prototype.toBlob) {
        onSaveReadyRef.current?.(() =>
          exportBothFacesPng(
            card,
            getThemeFinish(),
            releaseCount,
            posterAssets,
            releaseSpan,
            `opendal-card-${card.id}.png`
          )
        );
      }
    });

    // 2. Mount live interactive 3D WebGL model directly into the inline stage
    (async () => {
      const [engine, avatar] = await Promise.all([
        getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl }),
        loadImageAsset(card.pic ? pictures + card.pic : ""),
      ]);
      if (disposed) return;
      if (!engine) {
        setFallback2d(true);
        return;
      }

      const { THREE, scene, camera, renderer, root, uniforms, invMat } = engine;
      const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      const finePointer = window.matchMedia("(hover: hover) and (pointer: fine)").matches;

      rendererDom = renderer.domElement;
      if (rendererDom.parentNode !== hostEl) {
        hostEl.appendChild(rendererDom);
      }

      const HALF_H = 5.4;
      const MAX_TILT_X = 0.56;
      // Worst-case 3D projected vertical & horizontal bounds across all rotY in [0, 2*PI] and |rotX| <= MAX_TILT_X
      const MAX_PROJ_H = CARD_W * Math.sin(MAX_TILT_X) + 6.31 * Math.cos(MAX_TILT_X) + 0.35;
      const MAX_PROJ_W = CARD_W + 0.35;
      let currentAspect = 1000 / 840;

      function computeInlineScale() {
        const worldW = 2 * HALF_H * currentAspect;
        const worldH = 2 * HALF_H;
        return Math.min((worldW * 0.9) / MAX_PROJ_W, (worldH * 0.9) / MAX_PROJ_H);
      }

      function resize() {
        const w = hostEl.clientWidth || 640;
        const h = hostEl.clientHeight || 540;
        currentAspect = w / h;
        camera.left = -HALF_H * currentAspect;
        camera.right = HALF_H * currentAspect;
        camera.top = HALF_H;
        camera.bottom = -HALF_H;
        camera.updateProjectionMatrix();
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        if (renderer.getPixelRatio() !== dpr) renderer.setPixelRatio(dpr);
        const targetW = Math.floor(w * dpr);
        const targetH = Math.floor(h * dpr);
        if (renderer.domElement.width !== targetW || renderer.domElement.height !== targetH) {
          renderer.setSize(w, h, false);
        }
        root.scale.setScalar(computeInlineScale());
      }

      function applyCurrentThemeFinish() {
        const finish = getThemeFinish();
        const bundle = engine.getTextureBundle(card, finish, releaseCount, avatar, releaseSpan);
        engine.applyFinishUniforms(finish, bundle, true);
        onSaveReadyRef.current?.(() => bundle.saveBothFacesPng(`opendal-card-${card.id}.png`));
      }

      root.position.set(0, 0, 0);
      root.rotation.set(0, 0, 0);
      resize();
      applyCurrentThemeFinish();

      // Render Frame 0 before hiding the 2D poster canvas (zero blank flash!)
      root.updateMatrixWorld(true);
      uniforms.uView.value
        .copy(camera.position)
        .applyMatrix4(invMat.copy(root.matrixWorld).invert())
        .normalize();
      uniforms.uTime.value = 0;
      renderer.render(scene, camera);
      setWebglReady(true);

      themeObserver = new MutationObserver(() => {
        paintPoster();
        applyCurrentThemeFinish();
      });
      themeObserver.observe(document.documentElement, {
        attributes: true,
        attributeFilter: ["data-theme"],
      });

      let dragging = false;
      let pointerDownInfo = null;
      let lastPointer = { x: 0, y: 0 };
      let baseRotY = 0;
      let baseRotX = 0;
      let hoverX = 0;
      let hoverY = 0;
      let rotX = 0;
      let rotY = 0;
      let isBackSide = false;
      let lastTime = performance.now();
      let elapsed = 0;

      function syncSideFlag(angleY) {
        const nowBack = Math.cos(angleY) < 0;
        if (nowBack !== isBackSide) {
          isBackSide = nowBack;
          setFlipped(nowBack);
        }
      }

      function flipCard() {
        const currentHalfTurns = Math.round(baseRotY / Math.PI);
        baseRotY = (currentHalfTurns + 1) * Math.PI;
        baseRotX = 0;
        syncSideFlag(baseRotY);
      }

      hostEl.addEventListener(
        "pointerdown",
        (e) => {
          if (e.button !== 0) return;
          dragging = true;
          hoverX = 0;
          hoverY = 0;
          pointerDownInfo = { x: e.clientX, y: e.clientY, maxDist: 0, time: performance.now() };
          lastPointer = { x: e.clientX, y: e.clientY };
          try {
            hostEl.setPointerCapture(e.pointerId);
          } catch {
            // Ignore synthetic pointer events
          }
        },
        { signal }
      );

      hostEl.addEventListener(
        "pointermove",
        (e) => {
          if (dragging) {
            const dx = e.clientX - lastPointer.x;
            const dy = e.clientY - lastPointer.y;
            if (pointerDownInfo) {
              const dist = Math.hypot(e.clientX - pointerDownInfo.x, e.clientY - pointerDownInfo.y);
              if (dist > pointerDownInfo.maxDist) pointerDownInfo.maxDist = dist;
            }
            baseRotY += dx * 0.0092;
            baseRotX = THREE.MathUtils.clamp(baseRotX + dy * 0.006, -MAX_TILT_X, MAX_TILT_X);
            lastPointer = { x: e.clientX, y: e.clientY };
            syncSideFlag(baseRotY);
            return;
          }
          if (!finePointer || reduced) return;
          const r = hostEl.getBoundingClientRect();
          if (!r.width || !r.height) return;
          const nx = THREE.MathUtils.clamp(((e.clientX - r.left) / r.width) * 2 - 1, -1, 1);
          const ny = THREE.MathUtils.clamp(((e.clientY - r.top) / r.height) * 2 - 1, -1, 1);
          hoverY = nx * 0.22;
          hoverX = ny * 0.16;
        },
        { signal }
      );

      hostEl.addEventListener(
        "pointerup",
        () => {
          if (!dragging) return;
          dragging = false;
          const info = pointerDownInfo;
          pointerDownInfo = null;
          if (info && info.maxDist <= 6 && performance.now() - info.time < 420) {
            flipCard();
          }
        },
        { signal }
      );

      hostEl.addEventListener(
        "pointercancel",
        () => {
          dragging = false;
          pointerDownInfo = null;
        },
        { signal }
      );

      hostEl.addEventListener(
        "pointerleave",
        () => {
          if (!dragging) {
            hoverX = 0;
            hoverY = 0;
          }
        },
        { signal }
      );

      hostEl.addEventListener(
        "keydown",
        (e) => {
          if (e.key === " " || e.key === "Enter") {
            e.preventDefault();
            flipCard();
          } else if (e.key === "ArrowLeft") {
            e.preventDefault();
            baseRotY -= 0.2;
            syncSideFlag(baseRotY);
          } else if (e.key === "ArrowRight") {
            e.preventDefault();
            baseRotY += 0.2;
            syncSideFlag(baseRotY);
          }
        },
        { signal }
      );

      resizeObserver = new ResizeObserver(resize);
      resizeObserver.observe(hostEl);

      function frame(now) {
        if (disposed) return;
        const dt = Math.min((now - lastTime) / 1000, 0.05) || 0.016;
        lastTime = now;
        if (!document.hidden) elapsed += dt;

        const targetX = THREE.MathUtils.clamp(baseRotX + hoverX, -MAX_TILT_X, MAX_TILT_X);
        const targetY = baseRotY + hoverY;
        const ease = reduced ? 1 : 1 - Math.exp(-dt * 9.5);
        rotX += (targetX - rotX) * ease;
        rotY += (targetY - rotY) * ease;
        root.rotation.set(rotX, rotY, 0);

        root.updateMatrixWorld(true);
        uniforms.uView.value
          .copy(camera.position)
          .applyMatrix4(invMat.copy(root.matrixWorld).invert())
          .normalize();
        uniforms.uTime.value = reduced ? 0 : elapsed;

        renderer.render(scene, camera);
        rafId = requestAnimationFrame(frame);
      }

      rafId = requestAnimationFrame(frame);
    })();

    return () => {
      disposed = true;
      setWebglReady(false);
      listeners.abort();
      cancelAnimationFrame(rafId);
      resizeObserver?.disconnect();
      themeObserver?.disconnect();
      onSaveReadyRef.current?.(null);
      if (rendererDom && rendererDom.parentNode === hostEl) {
        hostEl.removeChild(rendererDom);
      }
    };
  }, [fallback2d, card, glbUrl, featherWatermarkUrl, logo, pictures, releaseCount, releaseSpan]);

  // Graceful 2D/CSS fallback when WebGL is unavailable (e.g. --disable-webgl)
  useEffect(() => {
    if (typeof window === "undefined" || !fallback2d) return undefined;
    const btn = fallbackBtnRef.current;
    const stageWrap = fallbackStageRef.current;
    const hintEl = fallbackHintRef.current;
    if (!btn || !stageWrap) return undefined;

    let aborted = false;
    const env = { releases: releases || [], releaseCount, first, face: null };
    const stage = mountLegacyStage(btn, { card, env, hint: hintEl, pointerArea: stageWrap });
    const pic = card.pic ? pictures + card.pic : "";
    const ready = Promise.all([
      markReady(logo),
      face(pic).then((f) => {
        env.face = f;
      }),
    ]).then(() => {
      if (!aborted) stage.redraw();
    });

    if (HTMLCanvasElement.prototype.toBlob) {
      onSaveReadyRef.current?.(async () => {
        await ready;
        stage.save(`opendal-card-${card.id}.png`);
      });
    }

    return () => {
      aborted = true;
      onSaveReadyRef.current?.(null);
      stage.destroy();
    };
  }, [fallback2d, card, releases, releaseCount, first, pictures, logo]);

  if (fallback2d) {
    return (
      <div className="stage odl-c3d-inline-stage" ref={fallbackStageRef}>
        <button
          ref={fallbackBtnRef}
          className="card3d"
          type="button"
          aria-label={`${card.name}'s contributor card. Turn it over`}
          aria-pressed="false"
          aria-describedby={describedBy}
        >
          <CardSurface twoSided />
        </button>
        <div className="stage-foot">
          <p className="stage-hint" ref={fallbackHintRef} aria-live="polite" />
        </div>
      </div>
    );
  }

  const hint = isTouch
    ? flipped
      ? "Tap to flip back · Drag to rotate 360°"
      : "Tap to turn over · Drag to rotate 360°"
    : flipped
      ? "Click to turn back · Drag to rotate 360°"
      : "Click to turn over · Drag to rotate 360°";

  return (
    <div className="stage odl-c3d-inline-stage">
      <div
        ref={canvasHostRef}
        className="odl-c3d-inline-host"
        data-ready={webglReady ? "true" : undefined}
        role="button"
        tabIndex={0}
        aria-label={`${card.name}'s 3D contributor card. Drag to rotate 360 degrees, click or press Enter to flip.`}
        aria-pressed={flipped}
        aria-describedby={describedBy}
      >
        {!webglReady && (
          <canvas
            ref={posterCanvasRef}
            className="odl-c3d-poster"
            aria-hidden="true"
          />
        )}
      </div>
      <div className="stage-foot">
        <p className="stage-hint" aria-live="polite">
          {hint}
        </p>
      </div>
    </div>
  );
}
