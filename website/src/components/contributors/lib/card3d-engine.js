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

// Persistent pre-warmed Three.js engine singleton for 60/120fps 2D->3D transitions:
// - Preloads Three.js, GLTFLoader, opendal-card.glb, and static SVGs during idle time
// - Keeps ONE persistent WebGLRenderer + compiled ShaderMaterials across inspections
// - Maintains a small LRU cache of generated card texture bundles

import { getThemeFinish } from "./card3d-tiers";
import { loadOrBuildCardMesh } from "./card3d-mesh";
import { CARD_VERTEX, FRONT_FRAGMENT, BACK_FRAGMENT, EDGE_FRAGMENT } from "./card3d-shaders";
import { buildThreeTextures, loadImageAsset } from "./card3d-textures";

const MAX_TEXTURE_CACHE = 4;
let enginePromise = null;
let webglUnavailable = false;
let webglProbed = false;
const textureCache = new Map();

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

    return {
      THREE,
      scene,
      camera,
      renderer,
      root,
      uniforms,
      dummyTex,
      staticAssets,
      invMat: new THREE.Matrix4(),
      getTextureBundle(card, nextFinish, releaseCount, avatarImg, releaseSpan) {
        const key = `${card.id}|${nextFinish.id}|${avatarImg ? "av" : "no"}`;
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
    };
  })().catch(() => {
    webglUnavailable = true;
    enginePromise = null;
    return null;
  });

  return enginePromise;
}

export function prewarmCard3DEngine(opts) {
  if (typeof window === "undefined" || enginePromise) return;
  const run = () => {
    getOrCreateCard3DEngine(opts).catch(() => {});
  };
  if (typeof window.requestIdleCallback === "function") {
    window.requestIdleCallback(run, { timeout: 1200 });
  } else {
    window.setTimeout(run, 180);
  }
}

export async function prebuildCardFront(opts, card, releaseCount, pictures, releaseSpan) {
  if (typeof window === "undefined" || !card) return;
  try {
    const engine = await getOrCreateCard3DEngine(opts);
    if (!engine) return;
    const avatarImg = await loadImageAsset(card.pic ? pictures + card.pic : "");
    const finish = getThemeFinish();
    const bundle = engine.getTextureBundle(card, finish, releaseCount, avatarImg, releaseSpan);
    // Pre-upload front textures to GPU so the first click has zero upload stall
    if (engine.renderer && bundle.tBase && !bundle._gpuUploaded) {
      engine.renderer.initTexture(bundle.tBase);
      engine.renderer.initTexture(bundle.tTopo);
      engine.renderer.initTexture(bundle.tInk);
      engine.renderer.initTexture(bundle.tMask);
      bundle._gpuUploaded = true;
    }
  } catch {
    // Non-fatal background prebuild
  }
}
