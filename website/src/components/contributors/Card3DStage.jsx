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

import React, { useEffect, useRef, useState } from "react";
import useBaseUrl from "@docusaurus/useBaseUrl";
import useIsomorphicLayoutEffect from "@docusaurus/useIsomorphicLayoutEffect";
import CardSurface from "./CardSurface";
import { face, ready as markReady } from "./lib/card";
import { mount as mountLegacyStage } from "./lib/stage";
import { getThemeFinish } from "./lib/card3d-tiers";
import { drawCardPoster, exportBothFacesPng, loadImageAsset } from "./lib/card3d-textures";
import "./card3d-stage.css";

const MAX_TILT_X = 0.56;
const clamp = (value, limit) => Math.max(-limit, Math.min(limit, value));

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
  const portraitUrl = card.pic ? pictures + card.pic : "";
  const filename = `opendal-card-${card.id}.png`;

  const stageRef = useRef(null);
  const buttonRef = useRef(null);
  const posterRef = useRef(null);
  const hintRef = useRef(null);
  const fallbackStageRef = useRef(null);
  const pointerRef = useRef(null);
  const suppressClickRef = useRef(false);
  const hoverEnabledRef = useRef(false);
  // Inputs update the target pose even while the renderer is loading.
  const poseRef = useRef({ x: 0, y: 0, hoverX: 0, hoverY: 0 });

  const [mode, setMode] = useState("poster");
  const [flipped, setFlipped] = useState(false);
  const [isTouch, setIsTouch] = useState(false);
  const usingWebGL = mode === "loading" || mode === "webgl";
  const fallback = mode === "fallback";

  useEffect(() => {
    setIsTouch(window.matchMedia("(hover: none)").matches);
  }, []);

  useEffect(() => {
    let active = true;
    let posterAssets = {};
    function paintPoster() {
      if (!active || !posterRef.current) return;
      drawCardPoster(posterRef.current, card, getThemeFinish(), releaseCount, posterAssets);
    }

    paintPoster();
    const assets = Promise.all([
      loadImageAsset(logo),
      loadImageAsset(featherWatermarkUrl),
      loadImageAsset(portraitUrl),
    ]).then(([brandMark, featherWatermark, avatar]) => {
      posterAssets = { brandMark, featherWatermark, avatar };
      paintPoster();
      return posterAssets;
    });
    if (HTMLCanvasElement.prototype.toBlob) {
      onSaveReady(async () => {
        const loadedAssets = await assets;
        await exportBothFacesPng(card, getThemeFinish(), releaseCount, loadedAssets, releaseSpan, filename);
      });
    }

    const observer = new MutationObserver(paintPoster);
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    return () => {
      active = false;
      observer.disconnect();
      onSaveReady(null);
    };
  }, [card, logo, featherWatermarkUrl, portraitUrl, releaseCount, releaseSpan, filename, onSaveReady]);

  useEffect(() => {
    if (!usingWebGL) return undefined;
    const host = buttonRef.current;
    let active = true;
    let frameId;
    let canvas;
    let resizeObserver;
    let themeObserver;

    async function mountWebGL() {
      const { getOrCreateCard3DEngine, CARD_W, CARD_H } = await import("./lib/card3d-engine");
      if (!active) return;
      const engine = await getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl });
      if (!active) return;
      if (!engine) {
        setMode("fallback");
        return;
      }
      const avatar = await loadImageAsset(portraitUrl);
      if (!active) return;

      const { scene, camera, renderer, root, uniforms, invMat } = engine;
      const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      hoverEnabledRef.current = !reduced && window.matchMedia("(hover: hover) and (pointer: fine)").matches;
      canvas = renderer.domElement;
      canvas.setAttribute("aria-hidden", "true");
      host.appendChild(canvas);

      // Reserve enough space for the projected card throughout the allowed rotation.
      const halfHeight = 5.4;
      const maxHeight = CARD_W * Math.sin(MAX_TILT_X) + CARD_H * Math.cos(MAX_TILT_X) + 0.35;
      const maxWidth = CARD_W + 0.35;
      function resize() {
        const width = host.clientWidth || 640;
        const height = host.clientHeight || 540;
        const halfWidth = halfHeight * width / height;
        camera.left = -halfWidth;
        camera.right = halfWidth;
        camera.top = halfHeight;
        camera.bottom = -halfHeight;
        camera.updateProjectionMatrix();
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        if (renderer.getPixelRatio() !== dpr) renderer.setPixelRatio(dpr);
        if (canvas.width !== Math.floor(width * dpr) || canvas.height !== Math.floor(height * dpr)) {
          renderer.setSize(width, height, false);
        }
        root.scale.setScalar(Math.min(1.8 * halfWidth / maxWidth, 1.8 * halfHeight / maxHeight));
      }

      function applyTheme() {
        const finish = getThemeFinish();
        const bundle = engine.getTextureBundle(card, finish, releaseCount, avatar, releaseSpan);
        engine.applyFinishUniforms(finish, bundle);
        if (HTMLCanvasElement.prototype.toBlob) {
          onSaveReady(() => bundle.saveBothFacesPng(filename));
        }
      }

      let rotationX = 0;
      let rotationY = 0;
      let lastTime = performance.now();
      let elapsed = 0;
      function frame(now) {
        const dt = Math.min((now - lastTime) / 1000, 0.05) || 0.016;
        lastTime = now;
        if (!document.hidden) elapsed += dt;

        const { x, y, hoverX, hoverY } = poseRef.current;
        const ease = reduced ? 1 : 1 - Math.exp(-dt * 9.5);
        rotationX += (clamp(x + hoverX, MAX_TILT_X) - rotationX) * ease;
        rotationY += (y + hoverY - rotationY) * ease;
        root.rotation.set(rotationX, rotationY, 0);
        root.updateMatrixWorld(true);
        uniforms.uView.value
          .copy(camera.position)
          .applyMatrix4(invMat.copy(root.matrixWorld).invert())
          .normalize();
        uniforms.uTime.value = reduced ? 0 : elapsed;
        renderer.render(scene, camera);
        frameId = requestAnimationFrame(frame);
      }

      root.position.set(0, 0, 0);
      resize();
      applyTheme();
      frame(lastTime);
      setFlipped(Math.cos(poseRef.current.y) < 0);
      setMode("webgl");

      resizeObserver = new ResizeObserver(resize);
      resizeObserver.observe(host);
      themeObserver = new MutationObserver(applyTheme);
      themeObserver.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    }

    mountWebGL().catch(() => {
      if (active) setMode("fallback");
    });
    return () => {
      active = false;
      cancelAnimationFrame(frameId);
      resizeObserver?.disconnect();
      themeObserver?.disconnect();
      if (canvas?.parentNode === host) host.removeChild(canvas);
    };
  }, [usingWebGL, card, glbUrl, logo, featherWatermarkUrl, portraitUrl, releaseCount, releaseSpan, filename, onSaveReady]);

  useIsomorphicLayoutEffect(() => {
    if (!fallback) return undefined;
    let active = true;
    const env = { releases: releases || [], releaseCount, first, face: null };
    const stage = mountLegacyStage(buttonRef.current, {
      card,
      env,
      hint: hintRef.current,
      pointerArea: stageRef.current,
      initialBack: Math.cos(poseRef.current.y) < 0,
    });
    fallbackStageRef.current = stage;
    const ready = Promise.all([markReady(logo), face(portraitUrl)]).then(([, portrait]) => {
      if (active) {
        env.face = portrait;
        stage.redraw();
      }
    });
    if (HTMLCanvasElement.prototype.toBlob) {
      onSaveReady(async () => {
        await ready;
        await stage.save(filename);
      });
    }
    return () => {
      active = false;
      fallbackStageRef.current = null;
      stage.destroy();
    };
  }, [fallback, card, releases, releaseCount, first, logo, portraitUrl, filename, onSaveReady]);

  function updatePose() {
    if (mode === "poster") setMode("loading");
    if (mode === "webgl") setFlipped(Math.cos(poseRef.current.y) < 0);
  }

  function click(event) {
    if (event.detail && suppressClickRef.current) {
      suppressClickRef.current = false;
      return;
    }
    if (fallback) {
      fallbackStageRef.current?.flip();
      return;
    }
    const pose = poseRef.current;
    pose.y = (Math.round(pose.y / Math.PI) + 1) * Math.PI;
    pose.x = 0;
    updatePose();
  }

  function keyDown(event) {
    if (fallback || (event.key !== "ArrowLeft" && event.key !== "ArrowRight")) return;
    event.preventDefault();
    poseRef.current.y += event.key === "ArrowLeft" ? -0.2 : 0.2;
    updatePose();
  }

  function pointerDown(event) {
    if (!event.isPrimary || event.button !== 0) return;
    suppressClickRef.current = false;
    if (fallback) return;
    pointerRef.current = {
      id: event.pointerId,
      x: event.clientX,
      y: event.clientY,
      startedAt: event.timeStamp,
      dragged: false,
    };
    poseRef.current.hoverX = 0;
    poseRef.current.hoverY = 0;
    event.currentTarget.setPointerCapture(event.pointerId);
  }

  function pointerMove(event) {
    if (fallback || !event.isPrimary) return;
    const pose = poseRef.current;
    const pointer = pointerRef.current;
    if (pointer?.id === event.pointerId) {
      const dx = event.clientX - pointer.x;
      const dy = event.clientY - pointer.y;
      if (!pointer.dragged) {
        if (Math.hypot(dx, dy) <= 6) return;
        if (event.pointerType === "touch" && Math.abs(dy) > Math.abs(dx)) return;
        pointer.dragged = true;
      }
      pose.x = clamp(pose.x + dy * 0.006, MAX_TILT_X);
      pose.y += dx * 0.0092;
      pointer.x = event.clientX;
      pointer.y = event.clientY;
      updatePose();
      return;
    }
    if (mode !== "webgl" || event.pointerType !== "mouse" || !hoverEnabledRef.current) return;
    const rect = event.currentTarget.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    pose.hoverY = clamp((event.clientX - rect.left) * 2 / rect.width - 1, 1) * 0.22;
    pose.hoverX = clamp((event.clientY - rect.top) * 2 / rect.height - 1, 1) * 0.16;
  }

  function endPointer(event) {
    const pointer = pointerRef.current;
    if (pointer?.id !== event.pointerId) return;
    suppressClickRef.current = event.type !== "pointerup" || pointer.dragged || event.timeStamp - pointer.startedAt >= 420;
    pointerRef.current = null;
  }

  function pointerLeave() {
    poseRef.current.hoverX = 0;
    poseRef.current.hoverY = 0;
  }

  const action = flipped ? "turn back" : "turn over";
  const hint = mode === "loading" ? "Loading 3D card…" : `${isTouch ? "Tap" : "Click"} to ${action} · Drag to rotate 360°`;
  const controls = fallback ? "Press Enter or Space to flip." : "Press Enter or Space to flip, or use the left and right arrow keys to rotate.";
  return (
    <div className="stage odl-c3d-inline-stage" ref={stageRef}>
      <button
        ref={buttonRef}
        type="button"
        className={fallback ? "card3d" : "odl-c3d-inline-host"}
        data-ready={mode === "webgl" ? "true" : undefined}
        aria-label={`${card.name}'s contributor card. ${controls}`}
        aria-pressed={fallback ? undefined : flipped}
        aria-describedby={describedBy}
        onClick={click}
        onKeyDown={keyDown}
        onPointerDown={pointerDown}
        onPointerMove={pointerMove}
        onPointerUp={endPointer}
        onPointerCancel={endPointer}
        onLostPointerCapture={endPointer}
        onPointerLeave={pointerLeave}
      >
        {fallback && <CardSurface twoSided />}
        {(mode === "poster" || mode === "loading") && (
          <canvas ref={posterRef} className="odl-c3d-poster" aria-hidden="true" />
        )}
      </button>
      <div className="stage-foot">
        <p className="stage-hint" aria-live="polite" ref={hintRef}>{!fallback && hint}</p>
      </div>
    </div>
  );
}
