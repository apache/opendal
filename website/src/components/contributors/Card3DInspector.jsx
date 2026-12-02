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

// Butter-smooth 3D card inspector backed by the persistent pre-warmed WebGL engine:
// - Zero click stall: engine, GLB mesh, shaders, and centered card textures are pre-warmed
// - Atomic 2D->3D handoff: Frame 0 renders at the exact rack slot before hiding the 2D card
// - Continuous C2 cushioned Cubic Bezier arc with smooth velocity handoff into 360-deg drag
// - Retains OpenDAL's bottom Save image / Copy link / Share on X actions

import React, { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import useBaseUrl from "@docusaurus/useBaseUrl";
import { getThemeFinish } from "./lib/card3d-tiers";
import { CARD_W } from "./lib/card3d-mesh";
import { getOrCreateCard3DEngine } from "./lib/card3d-engine";
import { loadImageAsset } from "./lib/card3d-textures";
import "./card3d-inspector.css";

function evalCubicBezier(p0, p1, p2, p3, t) {
  const u = 1 - t;
  const tt = t * t;
  const uu = u * u;
  const uuu = uu * u;
  const ttt = tt * t;
  return {
    x: uuu * p0.x + 3 * uu * t * p1.x + 3 * u * tt * p2.x + ttt * p3.x,
    y: uuu * p0.y + 3 * uu * t * p1.y + 3 * u * tt * p2.y + ttt * p3.y,
    z: uuu * p0.z + 3 * uu * t * p1.z + 3 * u * tt * p2.z + ttt * p3.z,
  };
}

function easeOutQuart(t) {
  return 1 - Math.pow(1 - t, 4);
}

function easeOutCubic(t) {
  return 1 - Math.pow(1 - t, 3);
}

function easeInOutQuart(t) {
  return t < 0.5 ? 8 * t * t * t * t : 1 - Math.pow(-2 * t + 2, 4) / 2;
}

export default function Card3DInspector({
  card,
  getSlotRect,
  releaseCount,
  releaseSpan,
  pictures,
  logo,
  profileHref,
  returnFocusEl,
  initialTilt,
  onVisualReady,
  onLanded,
  onWebGLUnavailable,
  onClosed,
  onOpenProfile,
}) {
  const glbUrl = useBaseUrl("/models/opendal-card.glb");
  const featherWatermarkUrl = useBaseUrl("/img/apache_feather_watermark.svg");

  const overlayRef = useRef(null);
  const stageRef = useRef(null);
  const closeRef = useRef(null);
  const openerRef = useRef(null);
  const returnFocusElRef = useRef(returnFocusEl);
  const restoreFocusRef = useRef(true);
  const onVisualReadyRef = useRef(onVisualReady);
  const onLandedRef = useRef(onLanded);
  const onWebGLUnavailableRef = useRef(onWebGLUnavailable);
  const onClosedRef = useRef(onClosed);
  const onOpenProfileRef = useRef(onOpenProfile);
  const initialTiltRef = useRef(initialTilt);
  returnFocusElRef.current = returnFocusEl;
  initialTiltRef.current = initialTilt;
  onVisualReadyRef.current = onVisualReady;
  onLandedRef.current = onLanded;
  onWebGLUnavailableRef.current = onWebGLUnavailable;
  onClosedRef.current = onClosed;
  onOpenProfileRef.current = onOpenProfile;

  const [phase, setPhase] = useState("preparing");
  const [isTouch, setIsTouch] = useState(false);

  useEffect(() => {
    if (typeof window !== "undefined") {
      setIsTouch(window.matchMedia("(hover: none)").matches);
    }
  }, []);

  // Accessible modal dialog focus management + background scroll lock:
  // - Locks underlying document scroll while open (including PageDown/PageUp/Space/Arrow keys)
  // - Captures opener element on mount & immediately moves focus into the dialog (both motion modes)
  // - Traps Tab / Shift+Tab inside the dialog and handles Escape even during preparing
  // - Restores scroll lock and returns focus cleanly to the opener when dismissed
  useEffect(() => {
    if (typeof window === "undefined") return undefined;
    const html = document.documentElement;
    const body = document.body;
    const prevHtmlOverflow = html.style.overflow;
    const prevBodyOverflow = body.style.overflow;
    const prevBodyPaddingRight = body.style.paddingRight;
    const scrollbarW = window.innerWidth - html.clientWidth;
    html.style.overflow = "hidden";
    body.style.overflow = "hidden";
    if (scrollbarW > 0) {
      body.style.paddingRight = `${scrollbarW}px`;
    }

    const isUsableFocusTarget = (el) =>
      el instanceof HTMLElement &&
      el.isConnected &&
      el !== document.body &&
      el !== document.documentElement &&
      !el.hasAttribute("disabled");

    const active = document.activeElement;
    openerRef.current = isUsableFocusTarget(returnFocusElRef.current)
      ? returnFocusElRef.current
      : isUsableFocusTarget(active)
        ? active
        : null;
    restoreFocusRef.current = true;
    stageRef.current?.focus({ preventScroll: true });

    const scrollKeys = new Set(["PageDown", "PageUp", "Home", "End", "ArrowUp", "ArrowDown", " "]);
    const onKeyDown = (e) => {
      if (e.key === "Escape") {
        e.preventDefault();
        if (closeRef.current) closeRef.current();
        else onClosedRef.current?.();
        return;
      }
      if (scrollKeys.has(e.key)) {
        e.preventDefault();
        return;
      }
      if (e.key !== "Tab") return;
      const overlayEl = overlayRef.current;
      if (!overlayEl) return;
      const focusables = [
        ...overlayEl.querySelectorAll('[tabindex]:not([tabindex="-1"]), button:not([disabled]), a[href]'),
      ].filter((el) => el.offsetParent !== null);
      if (!focusables.length) {
        e.preventDefault();
        stageRef.current?.focus({ preventScroll: true });
        return;
      }
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      const currentActive = document.activeElement;
      if (e.shiftKey) {
        if (currentActive === first || !overlayEl.contains(currentActive)) {
          e.preventDefault();
          last.focus();
        }
      } else if (currentActive === last || !overlayEl.contains(currentActive)) {
        e.preventDefault();
        first.focus();
      }
    };

    window.addEventListener("keydown", onKeyDown, true);
    return () => {
      window.removeEventListener("keydown", onKeyDown, true);
      html.style.overflow = prevHtmlOverflow;
      body.style.overflow = prevBodyOverflow;
      body.style.paddingRight = prevBodyPaddingRight;
      if (!restoreFocusRef.current) return;
      const restore = () => {
        const preferred = returnFocusElRef.current;
        const opener = openerRef.current;
        const target = isUsableFocusTarget(preferred)
          ? preferred
          : isUsableFocusTarget(opener)
            ? opener
            : document.querySelector(".odl-c3d-slot-btn, a[data-open]");
        if (target) {
          const rect = target.getBoundingClientRect();
          if (rect.bottom < 0 || rect.top > window.innerHeight) {
            target.scrollIntoView({ block: "center", behavior: "instant" });
          }
          target.focus({ preventScroll: true });
        }
      };
      restore();
      if (document.activeElement === document.body) {
        requestAnimationFrame(restore);
      }
    };
  }, []);

  useEffect(() => {
    if (typeof window === "undefined") return undefined;
    const stageEl = stageRef.current;
    if (!stageEl) return undefined;

    let disposed = false;
    let rafId = 0;
    let backIdleId = 0;
    let rendererDom = null;
    let resizeObserver = null;
    let themeObserver = null;
    const listeners = new AbortController();
    const { signal } = listeners;

    (async () => {
      const [engine, avatar] = await Promise.all([
        getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl }),
        loadImageAsset(card.pic ? pictures + card.pic : ""),
      ]);
      if (disposed) return;
      if (!engine) {
        // WebGL unavailable (e.g. --disable-webgl): notify host to fall back cleanly to 2D card
        if (onWebGLUnavailableRef.current) {
          onWebGLUnavailableRef.current();
        } else if (onOpenProfileRef.current) {
          restoreFocusRef.current = false;
          onOpenProfileRef.current();
        } else {
          onClosedRef.current?.();
        }
        return;
      }

      const { THREE, scene, camera, renderer, root, uniforms, dummyTex, invMat } = engine;
      const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

      rendererDom = renderer.domElement;
      if (rendererDom.parentNode !== stageEl) {
        stageEl.appendChild(rendererDom);
      }

      let currentHalfH = 5.4;
      let currentAspect = 1.6;
      let targetZoom = 1.0;
      let state = "entering";
      let currentBundle = null;
      let baseFoil = 0.72;
      let baseSparkle = 0.48;
      let sheenMix = reduced ? 1 : 0;

      const BASE_HALF_H = 5.4;
      const MAX_TILT_X = 0.68;
      // Worst-case 3D projected vertical & horizontal bounds over all rotY in [0, 2*PI] and |rotX| <= MAX_TILT_X
      const MAX_PROJ_H = CARD_W * Math.sin(MAX_TILT_X) + 6.31 * Math.cos(MAX_TILT_X) + 0.3;
      const MAX_PROJ_W = CARD_W + 0.3;
      const inspectY = 0.08;

      function getInspectScale() {
        const vw = stageEl.clientWidth || window.innerWidth;
        const vh = stageEl.clientHeight || window.innerHeight;
        const baseWorldW = 2 * BASE_HALF_H * currentAspect;
        // Reserve clear top/bottom viewport margin so extreme 3D diagonal rotations never touch canvas edges
        const safeHalfH = BASE_HALF_H - Math.abs(inspectY) - 0.42;
        const maxSafeScale = Math.min(
          (baseWorldW * 0.90) / MAX_PROJ_W,
          (safeHalfH * 2 * 0.94) / MAX_PROJ_H
        );
        const desiredPx = Math.min(vw * (vw < 700 ? 0.88 : 0.56), 680);
        const desiredScale = ((desiredPx / vw) * baseWorldW) / CARD_W;
        return Math.min(desiredScale, maxSafeScale);
      }

      function resize() {
        const w = stageEl.clientWidth || window.innerWidth;
        const h = stageEl.clientHeight || window.innerHeight;
        currentAspect = w / h;
        currentHalfH = 5.4 / targetZoom;
        camera.left = -currentHalfH * currentAspect;
        camera.right = currentHalfH * currentAspect;
        camera.top = currentHalfH;
        camera.bottom = -currentHalfH;
        camera.updateProjectionMatrix();
        const dpr = renderer.getPixelRatio();
        const targetW = Math.floor(w * dpr);
        const targetH = Math.floor(h * dpr);
        if (renderer.domElement.width !== targetW || renderer.domElement.height !== targetH) {
          renderer.setSize(w, h, false);
        }
        if (state === "inspecting") {
          root.scale.setScalar(getInspectScale());
        }
      }
      resize();

      function rectToWorldPose(rect) {
        const vw = stageEl.clientWidth || window.innerWidth;
        const vh = stageEl.clientHeight || window.innerHeight;
        const cx = rect.left + rect.width * 0.5;
        const cy = rect.top + rect.height * 0.5;
        const ndcX = (cx / vw) * 2 - 1;
        const ndcY = 1 - (cy / vh) * 2;
        const worldW = 2 * currentHalfH * currentAspect;
        return {
          x: ndcX * currentHalfH * currentAspect,
          y: ndcY * currentHalfH,
          scale: ((rect.width / vw) * worldW) / CARD_W,
        };
      }

      function ensureBackReady() {
        if (!currentBundle || currentBundle.backReady) return;
        currentBundle.ensureBackTextures(uniforms);
      }

      function scheduleBackTextures() {
        if (backIdleId) {
          if (typeof window.cancelIdleCallback === "function") window.cancelIdleCallback(backIdleId);
          else window.clearTimeout(backIdleId);
          backIdleId = 0;
        }
        const run = () => {
          backIdleId = 0;
          if (!disposed) ensureBackReady();
        };
        if (typeof window.requestIdleCallback === "function") {
          backIdleId = window.requestIdleCallback(run, { timeout: 600 });
        } else {
          backIdleId = window.setTimeout(run, 32);
        }
      }

      function applyCurrentThemeFinish(includeBackNow = false) {
        const finish = getThemeFinish();
        const bundle = engine.getTextureBundle(card, finish, releaseCount, avatar, releaseSpan);
        currentBundle = bundle;
        uniforms.tBase.value = bundle.tBase;
        uniforms.tTopo.value = bundle.tTopo;
        uniforms.tInk.value = bundle.tInk;
        uniforms.tMask.value = bundle.tMask;
        uniforms.tBackBase.value = bundle.backReady ? bundle.tBackBase : dummyTex;
        uniforms.tBackInk.value = bundle.backReady ? bundle.tBackInk : dummyTex;
        uniforms.tBackMask.value = bundle.backReady ? bundle.tBackMask : dummyTex;
        baseFoil = finish.defaults.foil;
        baseSparkle = finish.defaults.sparkle;
        uniforms.uFoil.value = baseFoil * (0.16 + 0.84 * sheenMix);
        uniforms.uSparkle.value = baseSparkle * sheenMix;
        uniforms.uDepth.value = finish.defaults.depth;
        uniforms.uBgDepth.value = finish.defaults.bgDepth;
        uniforms.uTierMode.value = finish.shaderMode;
        uniforms.uEdgeBase.value.setRGB(...finish.palette.edgeBase);
        uniforms.uEdgeAccent.value.setRGB(...finish.palette.edgeAccent);
        uniforms.uLineGlow.value.setRGB(...finish.palette.lineGlow);
        uniforms.uSparkleA.value.setRGB(...finish.palette.sparkleA);
        uniforms.uSparkleB.value.setRGB(...finish.palette.sparkleB);
        if (includeBackNow) ensureBackReady();
      }

      applyCurrentThemeFinish(false);

      themeObserver = new MutationObserver(() => applyCurrentThemeFinish(state === "inspecting"));
      themeObserver.observe(document.documentElement, {
        attributes: true,
        attributeFilter: ["data-theme"],
      });

      let dragging = false;
      let pointerDownInfo = null;
      let lastPointer = { x: 0, y: 0 };
      let targetX = 0.04;
      let targetY = -0.14;
      const tilt0 = initialTiltRef.current || { rx: 0, ry: 0 };
      let rotX = -(tilt0.rx || 0);
      let rotY = tilt0.ry || 0;
      let lastTime = performance.now();
      let elapsed = 0;

      const startRect = getSlotRect?.();
      const startPose = startRect
        ? rectToWorldPose(startRect)
        : { x: 0, y: -0.2, scale: 0.56 };
      const endScale = getInspectScale();
      const arcSide = startPose.x >= 0 ? 1 : -1;
      const lateralEnter = Math.abs(startPose.x) > 0.25 ? arcSide * 0.72 : 0;

      let animCurve = null;
      if (reduced) {
        sheenMix = 1;
        uniforms.uFoil.value = baseFoil;
        uniforms.uSparkle.value = baseSparkle;
        root.position.set(0, inspectY, 0);
        root.scale.setScalar(endScale);
        rotX = targetX;
        rotY = targetY;
        root.rotation.set(rotX, rotY, 0);
        state = "inspecting";
        setPhase("inspecting");
        ensureBackReady();
        stageEl.focus({ preventScroll: true });
      } else {
        root.position.set(startPose.x, startPose.y, 0);
        root.scale.setScalar(startPose.scale);
        root.rotation.set(rotX, rotY, 0);
        const liftApexY = Math.max(startPose.y, inspectY) + 0.72;
        animCurve = {
          mode: "entering",
          startTime: null, // Anchored AFTER Frame 0 GPU upload to prevent any Frame-0 jump
          duration: 540,
          p0: { x: startPose.x, y: startPose.y, z: 0 },
          p1: { x: startPose.x + lateralEnter, y: liftApexY, z: 1.15 },
          p2: { x: -lateralEnter * 0.35, y: inspectY + 0.38, z: 0.45 },
          p3: { x: 0, y: inspectY, z: 0 },
          s0: startPose.scale,
          s1: endScale,
          rx0: rotX,
          rx1: targetX,
          ry0: rotY,
          ry1: targetY,
          rzPeak: lateralEnter ? -0.045 * arcSide : -0.018,
          rxPeak: -0.14,
        };
      }

      // Render Frame 0 synchronously at startPose so GPU textures are resident BEFORE hiding the 2D rack card
      root.updateMatrixWorld(true);
      uniforms.uView.value
        .copy(camera.position)
        .applyMatrix4(invMat.copy(root.matrixWorld).invert())
        .normalize();
      uniforms.uTime.value = 0;
      renderer.render(scene, camera);

      // Atomic 2D -> 3D handoff on the exact frame the WebGL canvas is already painted
      onVisualReadyRef.current?.();
      if (!reduced) setPhase("entering");

      function closeToRack() {
        if (state === "leaving") return;
        dragging = false;
        targetZoom = 1.0;
        resize();
        const endRect = getSlotRect?.();
        const endPose = endRect ? rectToWorldPose(endRect) : startPose;
        state = "leaving";
        setPhase("leaving");

        if (reduced) {
          onClosedRef.current?.();
          return;
        }

        const nearestFrontY = Math.round(rotY / (Math.PI * 2)) * Math.PI * 2;
        const p0 = { x: root.position.x, y: root.position.y, z: root.position.z };
        const lateralLeave = Math.abs(p0.x - endPose.x) > 0.25 ? Math.sign(endPose.x - p0.x) * 0.35 : 0;
        const leaveApexY = Math.max(p0.y, endPose.y) + 0.56;
        animCurve = {
          mode: "leaving",
          startTime: null,
          duration: 420,
          p0,
          p1: { x: p0.x + lateralLeave, y: leaveApexY, z: 0.85 },
          p2: { x: endPose.x, y: endPose.y + 0.32, z: 0.24 },
          p3: { x: endPose.x, y: endPose.y, z: 0 },
          s0: root.scale.x,
          s1: endPose.scale,
          rx0: rotX,
          rx1: 0,
          ry0: rotY,
          ry1: nearestFrontY,
          rzPeak: lateralLeave ? 0.032 : 0.012,
          rxPeak: -0.09,
        };
      }
      closeRef.current = closeToRack;

      stageEl.addEventListener(
        "pointerdown",
        (e) => {
          if (e.button !== 0 || state !== "inspecting") return;
          dragging = true;
          pointerDownInfo = { x: e.clientX, y: e.clientY, maxDist: 0, time: performance.now() };
          lastPointer = { x: e.clientX, y: e.clientY };
          try {
            stageEl.setPointerCapture(e.pointerId);
          } catch {
            // Ignore synthetic pointer events
          }
        },
        { signal }
      );

      stageEl.addEventListener(
        "pointermove",
        (e) => {
          if (!dragging) return;
          const dx = e.clientX - lastPointer.x;
          const dy = e.clientY - lastPointer.y;
          if (pointerDownInfo) {
            const dist = Math.hypot(e.clientX - pointerDownInfo.x, e.clientY - pointerDownInfo.y);
            if (dist > pointerDownInfo.maxDist) pointerDownInfo.maxDist = dist;
          }
          targetY += dx * 0.0088;
          targetX = THREE.MathUtils.clamp(targetX + dy * 0.006, -0.68, 0.68);
          if (Math.abs(targetY) > 0.32) ensureBackReady();
          lastPointer = { x: e.clientX, y: e.clientY };
        },
        { signal }
      );

      stageEl.addEventListener(
        "pointerup",
        () => {
          if (!dragging) return;
          dragging = false;
          const info = pointerDownInfo;
          pointerDownInfo = null;
          if (state === "inspecting" && info && info.maxDist <= 6 && performance.now() - info.time < 420) {
            closeToRack();
          }
        },
        { signal }
      );

      stageEl.addEventListener(
        "pointercancel",
        () => {
          dragging = false;
          pointerDownInfo = null;
        },
        { signal }
      );

      stageEl.addEventListener(
        "wheel",
        (e) => {
          if (state !== "inspecting") return;
          e.preventDefault();
          targetZoom = THREE.MathUtils.clamp(targetZoom - e.deltaY * 0.001, 0.8, 1.38);
          resize();
        },
        { passive: false, signal }
      );

      window.addEventListener(
        "keydown",
        (e) => {
          const k = e.key.toLowerCase();
          if (k === "arrowleft") {
            e.preventDefault();
            ensureBackReady();
            targetY -= 0.16;
          } else if (k === "arrowright") {
            e.preventDefault();
            ensureBackReady();
            targetY += 0.16;
          }
        },
        { signal }
      );

      resizeObserver = new ResizeObserver(resize);
      resizeObserver.observe(stageEl);

      function frame(now) {
        if (disposed) return;
        const dt = Math.min((now - lastTime) / 1000, 0.05) || 0.016;
        lastTime = now;
        if (!document.hidden) elapsed += dt;

        let finishAfterRender = false;
        if (animCurve) {
          if (animCurve.startTime === null) animCurve.startTime = now;
          const rawT = Math.min(1, (now - animCurve.startTime) / animCurve.duration);
          if (animCurve.mode === "entering") {
            const t = easeOutQuart(rawT);
            const pos = evalCubicBezier(animCurve.p0, animCurve.p1, animCurve.p2, animCurve.p3, t);
            root.position.set(pos.x, pos.y, pos.z);
            root.scale.setScalar(THREE.MathUtils.lerp(animCurve.s0, animCurve.s1, t));
            const liftArc = Math.sin(rawT * Math.PI) * (1 - rawT * 0.25);
            rotX = THREE.MathUtils.lerp(animCurve.rx0, animCurve.rx1, t) + liftArc * animCurve.rxPeak;
            rotY = THREE.MathUtils.lerp(animCurve.ry0, animCurve.ry1, t);
            root.rotation.set(rotX, rotY, liftArc * animCurve.rzPeak);
            sheenMix = easeOutCubic(rawT);
            uniforms.uFoil.value = baseFoil * (0.16 + 0.84 * sheenMix);
            uniforms.uSparkle.value = baseSparkle * sheenMix;
            if (rawT >= 1) {
              animCurve = null;
              state = "inspecting";
              sheenMix = 1;
              uniforms.uFoil.value = baseFoil;
              uniforms.uSparkle.value = baseSparkle;
              setPhase("inspecting");
              root.position.set(0, inspectY, 0);
              root.scale.setScalar(getInspectScale());
              rotX = targetX;
              rotY = targetY;
              root.rotation.set(rotX, rotY, 0);
              stageEl.focus({ preventScroll: true });
              scheduleBackTextures();
            }
          } else if (animCurve.mode === "leaving") {
            const eased = easeInOutQuart(rawT);
            const pos = evalCubicBezier(animCurve.p0, animCurve.p1, animCurve.p2, animCurve.p3, eased);
            root.position.set(pos.x, pos.y, pos.z);
            root.scale.setScalar(THREE.MathUtils.lerp(animCurve.s0, animCurve.s1, eased));
            const liftArc = Math.sin(rawT * Math.PI);
            rotX = THREE.MathUtils.lerp(animCurve.rx0, animCurve.rx1, eased) + liftArc * animCurve.rxPeak;
            rotY = THREE.MathUtils.lerp(animCurve.ry0, animCurve.ry1, eased);
            root.rotation.set(rotX, rotY, liftArc * animCurve.rzPeak);
            sheenMix = 1 - easeOutCubic(rawT);
            uniforms.uFoil.value = baseFoil * (0.16 + 0.84 * sheenMix);
            uniforms.uSparkle.value = baseSparkle * sheenMix;
            if (rawT >= 1) {
              const { p3, s1, ry1 } = animCurve;
              animCurve = null;
              sheenMix = 0;
              uniforms.uFoil.value = baseFoil * 0.16;
              uniforms.uSparkle.value = 0;
              root.position.set(p3.x, p3.y, 0);
              root.scale.setScalar(s1);
              root.rotation.set(0, ry1, 0);
              finishAfterRender = true;
            }
          }
        } else {
          const ease = reduced ? 1 : 1 - Math.exp(-dt * 10);
          rotX += (targetX - rotX) * ease;
          rotY += (targetY - rotY) * ease;
          root.rotation.set(rotX, rotY, 0);
        }

        root.updateMatrixWorld(true);
        uniforms.uView.value
          .copy(camera.position)
          .applyMatrix4(invMat.copy(root.matrixWorld).invert())
          .normalize();
        uniforms.uTime.value = reduced ? 0 : elapsed;

        renderer.render(scene, camera);

        if (finishAfterRender) {
          // Reveal the 2D resting card underneath BEFORE detaching WebGL on the next frame (zero blink!)
          onLandedRef.current?.();
          rafId = requestAnimationFrame(() => {
            if (!disposed) onClosedRef.current?.();
          });
          return;
        }
        rafId = requestAnimationFrame(frame);
      }

      rafId = requestAnimationFrame(frame);
    })();

    return () => {
      disposed = true;
      listeners.abort();
      cancelAnimationFrame(rafId);
      if (backIdleId) {
        if (typeof window.cancelIdleCallback === "function") window.cancelIdleCallback(backIdleId);
        else window.clearTimeout(backIdleId);
      }
      resizeObserver?.disconnect();
      themeObserver?.disconnect();
      if (rendererDom && rendererDom.parentNode === stageEl) {
        stageEl.removeChild(rendererDom);
      }
    };
  }, [card, glbUrl, featherWatermarkUrl, logo, pictures, releaseCount, releaseSpan]);

  if (typeof document === "undefined") return null;

  const hintText = isTouch
    ? "Drag to rotate 360° · Tap to put down"
    : "Drag to rotate 360° · Scroll to zoom · Click or Esc to put down";

  return createPortal(
    <div
      ref={overlayRef}
      className="odl-c3d-overlay"
      data-state={phase}
      role="dialog"
      aria-modal="true"
      aria-label={`${card.name}'s 3D contributor card. Drag to rotate, click or press Escape to put down.`}
    >
      <div className="odl-c3d-scrim" onClick={() => closeRef.current?.()} />
      <div ref={stageRef} className="odl-c3d-stage" tabIndex={0} />
      <div className="odl-c3d-foot" onClick={(e) => e.stopPropagation()}>
        <p className="odl-c3d-hint">{hintText}</p>
        {profileHref && (
          <a
            href={profileHref}
            className="odl-c3d-profile-link"
            onClick={(e) => {
              e.stopPropagation();
              if (onOpenProfile) {
                e.preventDefault();
                restoreFocusRef.current = false;
                onOpenProfile();
              }
            }}
          >
            View {card.name}’s full profile →
          </a>
        )}
      </div>
    </div>,
    document.body
  );
}
