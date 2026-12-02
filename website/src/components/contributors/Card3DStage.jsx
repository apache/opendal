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

// Profile page contributor card stage (/community/contributors/<id>):
// - Renders the resting hero card inline at OpenDAL's canonical 33rem proportion with subtle hover tilt
// - Prewarms the persistent Three.js engine + card textures in idle for instant zero-stall pick-up
// - Clicking (or pressing Enter/Space) picks the card up along a cushioned Cubic Bezier arc into
//   the full-viewport 3D metallic inspector (zero clipping at any angle, 360-deg drag, scroll zoom)
// - Gracefully falls back to OpenDAL's original 2D/CSS CardSurface when WebGL is unavailable

import React, { useEffect, useRef, useState } from "react";
import useBaseUrl from "@docusaurus/useBaseUrl";
import Card3DInspector from "./Card3DInspector";
import CardSurface from "./CardSurface";
import { face, ready as markReady } from "./lib/card";
import { mount as mountLegacyStage } from "./lib/stage";
import { getThemeFinish } from "./lib/card3d-tiers";
import {
  getOrCreateCard3DEngine,
  isWebGLUnavailable,
  prebuildCardFront,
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

  const slotBtnRef = useRef(null);
  const previewCanvasRef = useRef(null);
  const hoverTiltRef = useRef({ rx: 0, ry: 0 });
  const pickupTiltRef = useRef({ rx: 0, ry: 0 });
  const fallbackStageRef = useRef(null);
  const fallbackBtnRef = useRef(null);
  const fallbackHintRef = useRef(null);
  const onSaveReadyRef = useRef(onSaveReady);
  onSaveReadyRef.current = onSaveReady;

  const [isTouch, setIsTouch] = useState(false);
  const [inspecting, setInspecting] = useState(false);
  const [drawnOut, setDrawnOut] = useState(false);
  const [fallback2d, setFallback2d] = useState(() => isWebGLUnavailable());

  // Resting hero preview canvas + idle 3D engine/texture prewarm
  useEffect(() => {
    if (typeof window === "undefined" || fallback2d) return undefined;
    setIsTouch(window.matchMedia("(hover: none)").matches);

    let active = true;
    let assetsCache = null;

    const paintPreview = () => {
      if (!active || !previewCanvasRef.current || !assetsCache) return;
      drawRackFrontInto(
        previewCanvasRef.current,
        card,
        getThemeFinish(),
        releaseCount,
        assetsCache,
        1.5
      );
    };

    Promise.all([
      loadImageAsset(logo),
      loadImageAsset(featherWatermarkUrl),
      loadImageAsset(card.pic ? pictures + card.pic : ""),
    ]).then(([brandMark, featherWatermark, avatar]) => {
      if (!active) return;
      assetsCache = { brandMark, featherWatermark, avatar };
      paintPreview();
      if (HTMLCanvasElement.prototype.toBlob) {
        onSaveReadyRef.current?.(() =>
          exportBothFacesPng(
            card,
            getThemeFinish(),
            releaseCount,
            assetsCache,
            releaseSpan,
            `opendal-card-${card.id}.png`
          )
        );
      }
    });

    const themeObs = new MutationObserver(paintPreview);
    themeObs.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });

    // Silently prewarm WebGL engine & pre-upload this card's front textures so pick-up has 0ms stall
    const prewarmTimer = window.setTimeout(async () => {
      const opts = { glbUrl, logo, featherWatermarkUrl };
      const engine = await getOrCreateCard3DEngine(opts);
      if (!active) return;
      if (!engine) {
        setFallback2d(true);
        return;
      }
      prebuildCardFront(opts, card, releaseCount, pictures, releaseSpan);
    }, 80);

    return () => {
      active = false;
      window.clearTimeout(prewarmTimer);
      themeObs.disconnect();
      onSaveReadyRef.current?.(null);
    };
  }, [fallback2d, card, glbUrl, featherWatermarkUrl, logo, pictures, releaseCount, releaseSpan]);

  // Subtle hover parallax tilt on the resting hero card
  useEffect(() => {
    if (typeof window === "undefined" || fallback2d) return undefined;
    const btn = slotBtnRef.current;
    if (!btn) return undefined;
    const finePointer = window.matchMedia("(hover: hover) and (pointer: fine)").matches;
    const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (!finePointer || reduced) return undefined;

    const onMove = (e) => {
      const r = btn.getBoundingClientRect();
      if (!r.width || !r.height) return;
      const nx = Math.max(-1, Math.min(1, ((e.clientX - r.left) / r.width) * 2 - 1));
      const ny = Math.max(-1, Math.min(1, ((e.clientY - r.top) / r.height) * 2 - 1));
      const rxDeg = -ny * 5.5;
      const ryDeg = nx * 7;
      hoverTiltRef.current = {
        rx: (rxDeg * Math.PI) / 180,
        ry: (ryDeg * Math.PI) / 180,
      };
      btn.style.setProperty("--rx", `${rxDeg.toFixed(2)}deg`);
      btn.style.setProperty("--ry", `${ryDeg.toFixed(2)}deg`);
      btn.style.setProperty("--mx", `${((nx + 1) * 50).toFixed(1)}%`);
      btn.style.setProperty("--my", `${((ny + 1) * 50).toFixed(1)}%`);
    };
    const onLeave = () => {
      hoverTiltRef.current = { rx: 0, ry: 0 };
      btn.style.setProperty("--rx", "0deg");
      btn.style.setProperty("--ry", "0deg");
      btn.style.setProperty("--mx", "50%");
      btn.style.setProperty("--my", "50%");
    };

    btn.addEventListener("pointermove", onMove);
    btn.addEventListener("pointerleave", onLeave);
    return () => {
      btn.removeEventListener("pointermove", onMove);
      btn.removeEventListener("pointerleave", onLeave);
    };
  }, [fallback2d]);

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

  const pickUpCard = () => {
    if (isWebGLUnavailable()) {
      setFallback2d(true);
      return;
    }
    pickupTiltRef.current = { ...hoverTiltRef.current };
    hoverTiltRef.current = { rx: 0, ry: 0 };
    if (slotBtnRef.current) {
      slotBtnRef.current.style.setProperty("--rx", "0deg");
      slotBtnRef.current.style.setProperty("--ry", "0deg");
    }
    setDrawnOut(false);
    setInspecting(true);
  };

  const hint = isTouch
    ? "Tap the card to pick it up in 3D"
    : "Click the card to pick it up in 3D";

  return (
    <div className="stage odl-c3d-inline-stage">
      <button
        ref={slotBtnRef}
        type="button"
        className="odl-c3d-slot-btn"
        data-drawn-out={drawnOut ? "true" : undefined}
        aria-label={`Pick up ${card.name}'s 3D contributor card`}
        aria-haspopup="dialog"
        aria-expanded={inspecting}
        aria-describedby={describedBy}
        onClick={pickUpCard}
      >
        <span className="odl-c3d-slot-body">
          <canvas ref={previewCanvasRef} className="odl-c3d-slot-canvas" aria-hidden="true" />
          <span className="odl-c3d-slot-sheen" aria-hidden="true" />
        </span>
      </button>
      <div className="stage-foot">
        <p className="stage-hint" aria-live="polite">
          {hint}
        </p>
      </div>
      {inspecting && (
        <Card3DInspector
          card={card}
          releaseCount={releaseCount}
          releaseSpan={releaseSpan}
          pictures={pictures}
          logo={logo}
          returnFocusEl={slotBtnRef.current}
          initialTilt={pickupTiltRef.current}
          getSlotRect={() => slotBtnRef.current?.getBoundingClientRect() ?? null}
          onVisualReady={() => setDrawnOut(true)}
          onLanded={() => setDrawnOut(false)}
          onWebGLUnavailable={() => {
            setDrawnOut(false);
            setInspecting(false);
            setFallback2d(true);
          }}
          onClosed={() => {
            setDrawnOut(false);
            setInspecting(false);
          }}
        />
      )}
    </div>
  );
}
