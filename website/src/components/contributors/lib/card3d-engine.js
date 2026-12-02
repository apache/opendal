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

// Persistent Three.js engine singleton shared by directory static cards & inline 3D profile stage:
// - Lazily loads Three.js, GLTFLoader, opendal-card.glb, and static SVGs once per session
// - Keeps ONE persistent WebGLRenderer + compiled ShaderMaterials across routes
// - Renders pixel-identical offscreen static front snapshots for /community/contributors/
// - Maintains bounded LRU caches of GPU texture bundles and static front bitmaps

import { getThemeFinish } from "./card3d-tiers";
import { CARD_W, CARD_H, loadOrBuildCardMesh } from "./card3d-mesh";
import { CARD_VERTEX, FRONT_FRAGMENT, BACK_FRAGMENT, EDGE_FRAGMENT } from "./card3d-shaders";
import { buildThreeTextures, loadImageAsset } from "./card3d-textures";

const MAX_TEXTURE_CACHE = 4;
const MAX_STATIC_FRONT_CACHE = 12;
const STATIC_SNAP_W = 1200;
const STATIC_SNAP_H = Math.round(STATIC_SNAP_W * (CARD_H / CARD_W));

let enginePromise = null;
let webglUnavailable = false;
let webglProbed = false;
const textureCache = new Map();
const staticFrontCache = new Map();

function staticFrontKey(cardId, finishId, hasAvatar) {
  return `${cardId}|${finishId}|${hasAvatar ? "av" : "no"}`;
}

export function getCachedStaticFront(cardId, finishId, hasAvatar) {
  const key = staticFrontKey(cardId, finishId, hasAvatar);
  if (!staticFrontCache.has(key)) return null;
  const hit = staticFrontCache.get(key);
  staticFrontCache.delete(key);
  staticFrontCache.set(key, hit);
  return hit;
}

export function blitStaticFront(targetCanvas, snapshot) {
  if (!targetCanvas || !snapshot) return false;
  if (targetCanvas.width !== snapshot.width || targetCanvas.height !== snapshot.height) {
    targetCanvas.width = snapshot.width;
    targetCanvas.height = snapshot.height;
  }
  const ctx = targetCanvas.getContext("2d");
  ctx.setTransform(1, 0, 0, 1, 0, 0);
  ctx.clearRect(0, 0, targetCanvas.width, targetCanvas.height);
  ctx.drawImage(snapshot, 0, 0);
  return true;
}

export function isWebGLUnavailable() {
  if (webglUnavailable) return true;
  if (typeof document === "undefined" || webglProbed) return false;
  webglProbed = true;
  try {
    const probe = document.createElement("canvas");
    const gl =
      probe.getContext("webgl2") ||
      probe.getContext("webgl") ||
      probe.getContext("experimental-webgl");
    if (!gl) {
      webglUnavailable = true;
    } else {
      gl.getExtension("WEBGL_lose_context")?.loseContext();
    }
  } catch {
    webglUnavailable = true;
  }
  return webglUnavailable;
}

function makeDummyTexture(THREE) {
  const data = new Uint8Array([0, 0, 0, 0]);
  const tex = new THREE.DataTexture(data, 1, 1);
  tex.needsUpdate = true;
  return tex;
}

export function getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl }) {
  if (typeof window === "undefined" || webglUnavailable) return Promise.resolve(null);
  if (enginePromise) return enginePromise;

  enginePromise = (async () => {
    const [[THREE, { GLTFLoader }], brandMark, featherWatermark] = await Promise.all([
      Promise.all([import("three"), import("three/addons/loaders/GLTFLoader.js")]),
      loadImageAsset(logo),
      loadImageAsset(featherWatermarkUrl),
    ]);

    const scene = new THREE.Scene();
    const camera = new THREE.OrthographicCamera(-8, 8, 5, -5, 0.1, 100);
    camera.position.set(0, 0, 22);
    camera.lookAt(0, 0, 0);

    let renderer;
    try {
      renderer = new THREE.WebGLRenderer({
        antialias: true,
        alpha: true,
        preserveDrawingBuffer: false,
        powerPreference: "high-performance",
      });
    } catch {
      webglUnavailable = true;
      return null;
    }
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    renderer.toneMapping = THREE.ACESFilmicToneMapping;
    renderer.toneMappingExposure = 1.05;
    renderer.setClearColor(0x000000, 0);
    renderer.setSize(window.innerWidth || 1280, window.innerHeight || 720, false);

    const dummyTex = makeDummyTexture(THREE);
    const finish = getThemeFinish();
    const uniforms = {
      uTime: { value: 0 },
      uFoil: { value: finish.defaults.foil },
      uSparkle: { value: finish.defaults.sparkle },
      uDepth: { value: finish.defaults.depth },
      uBgDepth: { value: finish.defaults.bgDepth },
      uTierMode: { value: finish.shaderMode },
      uView: { value: new THREE.Vector3(0, 0, 1) },
      uEdgeBase: { value: new THREE.Color(...finish.palette.edgeBase) },
      uEdgeAccent: { value: new THREE.Color(...finish.palette.edgeAccent) },
      uLineGlow: { value: new THREE.Color(...finish.palette.lineGlow) },
      uSparkleA: { value: new THREE.Color(...finish.palette.sparkleA) },
      uSparkleB: { value: new THREE.Color(...finish.palette.sparkleB) },
      tBase: { value: dummyTex },
      tTopo: { value: dummyTex },
      tInk: { value: dummyTex },
      tMask: { value: dummyTex },
      tBackBase: { value: dummyTex },
      tBackInk: { value: dummyTex },
      tBackMask: { value: dummyTex },
    };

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
    const root = new THREE.Group();
    root.add(group);
    scene.add(root);

    // Pre-compile all 3 custom ShaderMaterials & warm GPU pipeline once during idle
    renderer.compile(scene, camera);
    renderer.render(scene, camera);

    const staticAssets = { brandMark, featherWatermark };

    function applyFinishUniforms(nextFinish, bundle, includeBack = false) {
      uniforms.tBase.value = bundle.tBase;
      uniforms.tTopo.value = bundle.tTopo;
      uniforms.tInk.value = bundle.tInk;
      uniforms.tMask.value = bundle.tMask;
      if (includeBack) {
        bundle.ensureBackTextures(uniforms);
        uniforms.tBackBase.value = bundle.tBackBase;
        uniforms.tBackInk.value = bundle.tBackInk;
        uniforms.tBackMask.value = bundle.tBackMask;
      }
      uniforms.uFoil.value = nextFinish.defaults.foil;
      uniforms.uSparkle.value = nextFinish.defaults.sparkle;
      uniforms.uDepth.value = nextFinish.defaults.depth;
      uniforms.uBgDepth.value = nextFinish.defaults.bgDepth;
      uniforms.uTierMode.value = nextFinish.shaderMode;
      uniforms.uEdgeBase.value.setRGB(...nextFinish.palette.edgeBase);
      uniforms.uEdgeAccent.value.setRGB(...nextFinish.palette.edgeAccent);
      uniforms.uLineGlow.value.setRGB(...nextFinish.palette.lineGlow);
      uniforms.uSparkleA.value.setRGB(...nextFinish.palette.sparkleA);
      uniforms.uSparkleB.value.setRGB(...nextFinish.palette.sparkleB);
    }

    const engine = {
      THREE,
      scene,
      camera,
      renderer,
      root,
      uniforms,
      dummyTex,
      staticAssets,
      invMat: new THREE.Matrix4(),
      applyFinishUniforms,
      getTextureBundle(card, nextFinish, releaseCount, avatarImg, releaseSpan) {
        const key = `${card.id}|${nextFinish.id}|${avatarImg ? "av" : "no"}|${card.first ? "f1" : "f0"}|${releaseSpan?.length || 0}`;
        if (textureCache.has(key)) {
          const hit = textureCache.get(key);
          textureCache.delete(key);
          textureCache.set(key, hit);
          return hit;
        }
        const bundle = buildThreeTextures(
          THREE,
          card,
          nextFinish,
          releaseCount,
          { ...staticAssets, avatar: avatarImg },
          releaseSpan
        );
        textureCache.set(key, bundle);
        while (textureCache.size > MAX_TEXTURE_CACHE) {
          const oldestKey = textureCache.keys().next().value;
          const oldest = textureCache.get(oldestKey);
          textureCache.delete(oldestKey);
          oldest?.dispose();
        }
        return bundle;
      },
      renderStaticFrontInto(targetCanvas, card, nextFinish, releaseCount, avatarImg, releaseSpan = []) {
        const hasAvatar = Boolean(avatarImg);
        const cached = getCachedStaticFront(card.id, nextFinish.id, hasAvatar);
        if (cached) {
          return blitStaticFront(targetCanvas, cached);
        }
        // Never interrupt a live mounted 3D profile stage
        if (renderer.domElement.isConnected) return false;

        const bundle = engine.getTextureBundle(card, nextFinish, releaseCount, avatarImg, releaseSpan);
        const prevDpr = renderer.getPixelRatio();
        const prevW = Math.max(1, Math.round(renderer.domElement.width / prevDpr));
        const prevH = Math.max(1, Math.round(renderer.domElement.height / prevDpr));
        const prevCam = {
          left: camera.left,
          right: camera.right,
          top: camera.top,
          bottom: camera.bottom,
        };
        const prevPos = root.position.clone();
        const prevRot = root.rotation.clone();
        const prevScale = root.scale.clone();
        const prevView = uniforms.uView.value.clone();
        const prevTime = uniforms.uTime.value;

        try {
          const pad = 1.004;
          camera.left = -CARD_W * 0.5 * pad;
          camera.right = CARD_W * 0.5 * pad;
          camera.top = CARD_H * 0.5 * pad;
          camera.bottom = -CARD_H * 0.5 * pad;
          camera.updateProjectionMatrix();

          renderer.setPixelRatio(1);
          renderer.setSize(STATIC_SNAP_W, STATIC_SNAP_H, false);

          root.position.set(0, 0, 0);
          root.rotation.set(0, 0, 0);
          root.scale.setScalar(1);
          root.updateMatrixWorld(true);

          applyFinishUniforms(nextFinish, bundle, false);
          uniforms.uView.value.set(0, 0, 1);
          uniforms.uTime.value = 0;

          renderer.render(scene, camera);

          const snap = document.createElement("canvas");
          snap.width = STATIC_SNAP_W;
          snap.height = STATIC_SNAP_H;
          snap.getContext("2d").drawImage(renderer.domElement, 0, 0, STATIC_SNAP_W, STATIC_SNAP_H);

          const key = staticFrontKey(card.id, nextFinish.id, hasAvatar);
          staticFrontCache.set(key, snap);
          while (staticFrontCache.size > MAX_STATIC_FRONT_CACHE) {
            const oldestKey = staticFrontCache.keys().next().value;
            const oldest = staticFrontCache.get(oldestKey);
            staticFrontCache.delete(oldestKey);
            if (oldest) {
              oldest.width = 0;
              oldest.height = 0;
            }
          }
          return blitStaticFront(targetCanvas, snap);
        } finally {
          camera.left = prevCam.left;
          camera.right = prevCam.right;
          camera.top = prevCam.top;
          camera.bottom = prevCam.bottom;
          camera.updateProjectionMatrix();
          root.position.copy(prevPos);
          root.rotation.copy(prevRot);
          root.scale.copy(prevScale);
          uniforms.uView.value.copy(prevView);
          uniforms.uTime.value = prevTime;
          renderer.setPixelRatio(prevDpr);
          renderer.setSize(prevW, prevH, false);
        }
      },
    };

    return engine;
  })().catch(() => {
    webglUnavailable = true;
    enginePromise = null;
    return null;
  });

  return enginePromise;
}
