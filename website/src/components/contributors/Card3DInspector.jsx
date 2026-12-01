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

// Full-viewport transparent Three.js WebGL card inspector with cushioned Cubic Bezier
// draw-out and click-to-return physics, 360-degree free drag rotation, and Blender GLB bevel.

import React, { useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import useBaseUrl from "@docusaurus/useBaseUrl";
import { TIERS, inferTier } from "./lib/card3d-tiers";
import { CARD_W, loadOrBuildCardMesh } from "./lib/card3d-mesh";
import { CARD_VERTEX, FRONT_FRAGMENT, BACK_FRAGMENT, EDGE_FRAGMENT } from "./lib/card3d-shaders";
import { buildThreeTextures, loadImageAsset } from "./lib/card3d-textures";
import { no4 } from "./text";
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

function easeOutBackCushioned(t) {
  const c1 = 1.18;
  const c3 = c1 + 1;
  return 1 + c3 * Math.pow(t - 1, 3) + c1 * Math.pow(t - 1, 2);
}

function easeInOutQuart(t) {
  return t < 0.5 ? 8 * t * t * t * t : 1 - Math.pow(-2 * t + 2, 4) / 2;
}

function easeOutCubic(t) {
  return 1 - Math.pow(1 - t, 3);
}

export default function Card3DInspector({
  card,
  getSlotRect,
  releaseCount,
  pictures,
  logo,
  profileHref,
  onClosed,
  onOpenProfile,
}) {
  const glbUrl = useBaseUrl("/models/opendal-card.glb");
  const featherUrl = useBaseUrl("/img/apache_feather_gold.svg");
  const featherMaskUrl = useBaseUrl("/img/apache_feather_rim_mask.svg");

  const stageRef = useRef(null);
  const controllerRef = useRef(null);
  const [phase, setPhase] = useState("entering");
  const [tierKey, setTierKey] = useState(() => inferTier(card));
  const [showingBack, setShowingBack] = useState(false);
  const [orbiting, setOrbiting] = useState(false);

  useEffect(() => {
    if (typeof window === "undefined") return undefined;
    const stageEl = stageRef.current;
    if (!stageEl) return undefined;

    let disposed = false;
    let rafId = 0;
    let renderer;
    let currentTextures;
    let resizeObserver;
    const listeners = new AbortController();
    const { signal } = listeners;

    (async () => {
      const [THREE, { GLTFLoader }] = await Promise.all([
        import("three"),
        import("three/addons/loaders/GLTFLoader.js"),
      ]);
      if (disposed) return;

      const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      const scene = new THREE.Scene();
      const camera = new THREE.OrthographicCamera(-8, 8, 5, -5, 0.1, 100);
      camera.position.set(0, 0, 22);
      camera.lookAt(0, 0, 0);

      renderer = new THREE.WebGLRenderer({
        antialias: true,
        alpha: true,
        preserveDrawingBuffer: true,
      });
      renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
      renderer.toneMapping = THREE.ACESFilmicToneMapping;
      renderer.toneMappingExposure = 1.05;
      renderer.setClearColor(0x000000, 0);
      stageEl.appendChild(renderer.domElement);

      let currentHalfH = 5.4;
      let currentAspect = 1.6;
      let targetZoom = 1.0;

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
        renderer.setSize(w, h);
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

      function getInspectScale() {
        const vw = stageEl.clientWidth || window.innerWidth;
        const vh = stageEl.clientHeight || window.innerHeight;
        const worldW = 2 * currentHalfH * currentAspect;
        const desiredPx = Math.min(vw * (vw < 700 ? 0.84 : 0.54), (vh - 170) * (1000 / 631) * 0.84, 680);
        return ((desiredPx / vw) * worldW) / CARD_W;
      }

      const initialTier = TIERS[inferTier(card)] || TIERS.standard;
      const uniforms = {
        uTime: { value: 0 },
        uFoil: { value: initialTier.defaults.foil },
        uSparkle: { value: initialTier.defaults.sparkle },
        uDepth: { value: initialTier.defaults.depth },
        uBgDepth: { value: initialTier.defaults.bgDepth },
        uTierMode: { value: initialTier.shaderMode },
        uView: { value: new THREE.Vector3(0, 0, 1) },
        uEdgeBase: { value: new THREE.Color(...initialTier.palette.edgeBase) },
        uEdgeAccent: { value: new THREE.Color(...initialTier.palette.edgeAccent) },
        uLineGlow: { value: new THREE.Color(...initialTier.palette.lineGlow) },
        uSparkleA: { value: new THREE.Color(...initialTier.palette.sparkleA) },
        uSparkleB: { value: new THREE.Color(...initialTier.palette.sparkleB) },
        tBase: { value: null },
        tTopo: { value: null },
        tInk: { value: null },
        tMask: { value: null },
        tBackBase: { value: null },
        tBackInk: { value: null },
        tBackMask: { value: null },
      };

      const [brandMark, apacheFeather, apacheFeatherMask, avatar] = await Promise.all([
        loadImageAsset(logo),
        loadImageAsset(featherUrl),
        loadImageAsset(featherMaskUrl),
        loadImageAsset(card.pic ? pictures + card.pic : ""),
      ]);
      if (disposed) return;

      const assets = { brandMark, apacheFeather, apacheFeatherMask, avatar };

      function applyTier(nextTierKey) {
        const tier = TIERS[nextTierKey] || TIERS.standard;
        const nextTex = buildThreeTextures(THREE, card, tier, releaseCount, assets);
        if (currentTextures) currentTextures.dispose();
        currentTextures = nextTex;
        uniforms.tBase.value = nextTex.tBase;
        uniforms.tTopo.value = nextTex.tTopo;
        uniforms.tInk.value = nextTex.tInk;
        uniforms.tMask.value = nextTex.tMask;
        uniforms.tBackBase.value = nextTex.tBackBase;
        uniforms.tBackInk.value = nextTex.tBackInk;
        uniforms.tBackMask.value = nextTex.tBackMask;
        uniforms.uFoil.value = tier.defaults.foil;
        uniforms.uSparkle.value = tier.defaults.sparkle;
        uniforms.uDepth.value = tier.defaults.depth;
        uniforms.uBgDepth.value = tier.defaults.bgDepth;
        uniforms.uTierMode.value = tier.shaderMode;
        uniforms.uEdgeBase.value.setRGB(...tier.palette.edgeBase);
        uniforms.uEdgeAccent.value.setRGB(...tier.palette.edgeAccent);
        uniforms.uLineGlow.value.setRGB(...tier.palette.lineGlow);
        uniforms.uSparkleA.value.setRGB(...tier.palette.sparkleA);
        uniforms.uSparkleB.value.setRGB(...tier.palette.sparkleB);
      }

      applyTier(initialTier.id);

      const materials = {
        front: new THREE.ShaderMaterial({
          uniforms,
          vertexShader: CARD_VERTEX,
          fragmentShader: FRONT_FRAGMENT,
          side: THREE.FrontSide,
        }),
        back: new THREE.ShaderMaterial({
          uniforms,
          vertexShader: CARD_VERTEX,
          fragmentShader: BACK_FRAGMENT,
          side: THREE.FrontSide,
        }),
        edge: new THREE.ShaderMaterial({
          uniforms,
          vertexShader: CARD_VERTEX,
          fragmentShader: EDGE_FRAGMENT,
          side: THREE.FrontSide,
        }),
      };

      const { group } = await loadOrBuildCardMesh(THREE, GLTFLoader, materials, glbUrl);
      if (disposed) return;

      const root = new THREE.Group();
      root.add(group);
      scene.add(root);

      let state = "entering";
      let auto = false;
      let dragging = false;
      let pointerDownInfo = null;
      let lastPointer = { x: 0, y: 0 };
      let targetX = 0.06;
      let targetY = -0.18;
      let rotX = 0;
      let rotY = 0;
      let lastBack = false;
      let lastTime = performance.now();
      let elapsed = 0;

      const startRect = getSlotRect?.();
      const startPose = startRect
        ? rectToWorldPose(startRect)
        : { x: 0, y: -0.6, scale: 0.48 };
      const endScale = getInspectScale();
      const arcSide = startPose.x >= 0 ? 1 : -1;

      let animCurve = null;
      if (reduced) {
        root.position.set(0, 0.12, 0);
        root.scale.setScalar(endScale);
        rotX = targetX;
        rotY = targetY;
        state = "inspecting";
        setPhase("inspecting");
      } else {
        root.position.set(startPose.x, startPose.y, 0);
        root.scale.setScalar(startPose.scale);
        animCurve = {
          mode: "entering",
          startTime: performance.now(),
          duration: 720,
          p0: { x: startPose.x, y: startPose.y, z: 0 },
          p1: { x: startPose.x + arcSide * 1.35, y: startPose.y + 2.75, z: 1.8 },
          p2: { x: -arcSide * 0.65, y: 1.35, z: 0.9 },
          p3: { x: 0, y: 0.12, z: 0 },
          s0: startPose.scale,
          s1: endScale,
          rx0: 0,
          rx1: targetX,
          ry0: 0,
          ry1: targetY,
          rzPeak: -0.085 * arcSide,
          rxPeak: -0.26,
        };
      }

      function closeToRack() {
        if (state !== "inspecting") return;
        auto = false;
        setOrbiting(false);
        dragging = false;
        targetZoom = 1.0;
        resize();
        const endRect = getSlotRect?.();
        const endPose = endRect ? rectToWorldPose(endRect) : startPose;
        state = "leaving";
        setPhase("leaving");

        if (reduced) {
          onClosed?.();
          return;
        }

        const nearestFrontY = Math.round(rotY / (Math.PI * 2)) * Math.PI * 2;
        const p0 = { x: root.position.x, y: root.position.y, z: root.position.z };
        animCurve = {
          mode: "leaving",
          startTime: performance.now(),
          duration: 580,
          p0,
          p1: { x: endPose.x + 0.95, y: Math.max(p0.y, endPose.y) + 2.4, z: 1.5 },
          p2: { x: endPose.x - 0.15, y: endPose.y + 0.85, z: 0.4 },
          p3: { x: endPose.x, y: endPose.y, z: 0 },
          s0: root.scale.x,
          s1: endPose.scale,
          rx0: rotX,
          rx1: 0,
          ry0: rotY,
          ry1: nearestFrontY,
          rzPeak: 0.065,
          rxPeak: -0.18,
        };
      }

      function flip() {
        auto = false;
        setOrbiting(false);
        const halfTurns = Math.round(targetY / Math.PI);
        const isBack = Math.abs(halfTurns) % 2 === 1;
        targetY = (halfTurns + (isBack ? -1 : 1)) * Math.PI + (isBack ? -0.16 : -0.14);
        targetX = 0.05;
      }

      function toggleAuto() {
        auto = !auto;
        setOrbiting(auto);
      }

      function savePng() {
        renderer.render(scene, camera);
        const side = Math.cos(rotY) < 0 ? "back" : "front";
        const a = document.createElement("a");
        a.download = `opendal-${card.id}-${side}.png`;
        a.href = renderer.domElement.toDataURL("image/png");
        a.click();
      }

      controllerRef.current = {
        closeToRack,
        flip,
        toggleAuto,
        savePng,
        setTier(nextKey) {
          setTierKey(nextKey);
          applyTier(nextKey);
        },
      };

      stageEl.addEventListener(
        "pointerdown",
        (e) => {
          if (e.button !== 0 || state !== "inspecting") return;
          dragging = true;
          auto = false;
          setOrbiting(false);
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
          if (k === "escape") {
            e.preventDefault();
            closeToRack();
          } else if (k === "f") {
            e.preventDefault();
            flip();
          } else if (k === "arrowleft") {
            e.preventDefault();
            auto = false;
            setOrbiting(false);
            targetY -= 0.16;
          } else if (k === "arrowright") {
            e.preventDefault();
            auto = false;
            setOrbiting(false);
            targetY += 0.16;
          }
        },
        { signal }
      );

      resizeObserver = new ResizeObserver(resize);
      resizeObserver.observe(stageEl);

      const invMat = new THREE.Matrix4();
      function frame(now) {
        if (disposed) return;
        const dt = Math.min((now - lastTime) / 1000, 0.1) || 0.016;
        lastTime = now;
        if (!document.hidden) elapsed += dt;

        if (animCurve) {
          const rawT = Math.min(1, (now - animCurve.startTime) / animCurve.duration);
          if (animCurve.mode === "entering") {
            const posT = easeOutCubic(rawT);
            const scaleT = easeOutBackCushioned(rawT);
            const pos = evalCubicBezier(animCurve.p0, animCurve.p1, animCurve.p2, animCurve.p3, posT);
            root.position.set(pos.x, pos.y, pos.z);
            root.scale.setScalar(animCurve.s0 + (animCurve.s1 - animCurve.s0) * scaleT);
            const liftArc = Math.sin(rawT * Math.PI);
            rotX = THREE.MathUtils.lerp(animCurve.rx0, animCurve.rx1, posT) + liftArc * animCurve.rxPeak;
            rotY = THREE.MathUtils.lerp(animCurve.ry0, animCurve.ry1, posT);
            root.rotation.set(rotX, rotY, liftArc * animCurve.rzPeak);
            if (rawT >= 1) {
              animCurve = null;
              state = "inspecting";
              setPhase("inspecting");
              root.position.set(0, 0.12, 0);
              rotX = targetX;
              rotY = targetY;
              stageEl.focus({ preventScroll: true });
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
            if (rawT >= 1) {
              animCurve = null;
              onClosed?.();
              return;
            }
          }
        } else {
          if (auto) {
            targetY += dt * 0.65;
            targetX = Math.sin(elapsed * 0.9) * 0.14;
          }
          const ease = reduced ? 1 : 1 - Math.exp(-dt * 8.5);
          rotX += (targetX - rotX) * ease;
          rotY += (targetY - rotY) * ease;
          root.rotation.set(rotX, rotY, 0);
        }

        root.updateMatrixWorld(true);
        const isBack = Math.cos(rotY) < 0;
        if (isBack !== lastBack) {
          lastBack = isBack;
          setShowingBack(isBack);
        }

        uniforms.uView.value
          .copy(camera.position)
          .applyMatrix4(invMat.copy(root.matrixWorld).invert())
          .normalize();
        uniforms.uTime.value = reduced && !auto ? 0 : elapsed;

        renderer.render(scene, camera);
        rafId = requestAnimationFrame(frame);
      }

      rafId = requestAnimationFrame(frame);
    })();

    return () => {
      disposed = true;
      listeners.abort();
      cancelAnimationFrame(rafId);
      resizeObserver?.disconnect();
      currentTextures?.dispose();
      renderer?.dispose();
      renderer?.domElement?.remove();
    };
  }, [card, glbUrl, featherUrl, featherMaskUrl, logo, pictures, releaseCount]);

  if (typeof document === "undefined") return null;

  return createPortal(
    <div className="odl-c3d-overlay" data-state={phase} role="dialog" aria-modal="true" aria-label={`${card.name}'s 3D contributor card`}>
      <div className="odl-c3d-scrim" onClick={() => controllerRef.current?.closeToRack()} />

      <div className="odl-c3d-hud odl-c3d-hud-top">
        <div className="odl-c3d-id">
          <strong>{card.name}</strong>
          <span>·</span>
          <span>No. {no4(card.no)}</span>
          <span>·</span>
          <span>{card.role}</span>
          <span>·</span>
          <span className="odl-c3d-side">{showingBack ? "BACK" : "FRONT"}</span>
        </div>
        <button type="button" className="odl-c3d-btn" onClick={() => controllerRef.current?.closeToRack()}>
          Put back · Esc
        </button>
      </div>

      <div ref={stageRef} className="odl-c3d-stage" tabIndex={0} />

      <div className="odl-c3d-hud odl-c3d-hud-bottom">
        <div className="odl-c3d-bar" onClick={(e) => e.stopPropagation()}>
          <div className="odl-c3d-group" role="group" aria-label="Material tier">
            {["standard", "silver", "obsidian", "founder"].map((key, idx) => (
              <button
                key={key}
                type="button"
                className={`odl-c3d-btn${tierKey === key ? " is-active" : ""}`}
                onClick={() => controllerRef.current?.setTier(key)}
              >
                0{idx + 1} {key}
              </button>
            ))}
          </div>
          <div className="odl-c3d-group">
            <button type="button" className="odl-c3d-btn" onClick={() => controllerRef.current?.flip()}>
              {showingBack ? "Show front" : "Turn over"}
            </button>
            <button
              type="button"
              className="odl-c3d-btn"
              aria-pressed={orbiting}
              onClick={() => controllerRef.current?.toggleAuto()}
            >
              {orbiting ? "Pause orbit" : "360° Orbit"}
            </button>
            <button type="button" className="odl-c3d-btn" onClick={() => controllerRef.current?.savePng()}>
              Save PNG
            </button>
            {profileHref && (
              <a
                href={profileHref}
                className="odl-c3d-btn"
                onClick={(e) => {
                  if (onOpenProfile) {
                    e.preventDefault();
                    onOpenProfile();
                  }
                }}
              >
                Full profile →
              </a>
            )}
            <button
              type="button"
              className="odl-c3d-btn odl-c3d-btn-primary"
              onClick={() => controllerRef.current?.closeToRack()}
            >
              Put back
            </button>
          </div>
        </div>
        <p className="odl-c3d-hint">
          Drag 360° to inspect front &amp; back · Scroll to zoom · Click card or backdrop to return to the rack
        </p>
      </div>
    </div>,
    document.body
  );
}
