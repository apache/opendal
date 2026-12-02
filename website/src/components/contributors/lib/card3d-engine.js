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

import { getThemeFinish } from "./card3d-tiers";
import { loadOrBuildCardMesh } from "./card3d-mesh";
import { CARD_VERTEX, FRONT_FRAGMENT, BACK_FRAGMENT, EDGE_FRAGMENT } from "./card3d-shaders";
import { buildThreeTextures, loadImageAsset } from "./card3d-textures";

export { CARD_W, CARD_H } from "./card3d-mesh";

const MAX_TEXTURE_CACHE = 4;
let enginePromise = null;
const textureCache = new Map();

function supportsWebGL() {
  try {
    const gl = document.createElement("canvas").getContext("webgl2");
    gl?.getExtension("WEBGL_lose_context")?.loseContext();
    return Boolean(gl);
  } catch {
    return false;
  }
}

function makeDummyTexture(THREE) {
  const data = new Uint8Array([0, 0, 0, 0]);
  const tex = new THREE.DataTexture(data, 1, 1);
  tex.needsUpdate = true;
  return tex;
}

export function getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl }) {
  if (typeof window === "undefined") return Promise.resolve(null);
  if (enginePromise) return enginePromise;

  enginePromise = (async () => {
    if (!supportsWebGL()) return null;
    const [[THREE, { GLTFLoader }], brandMark, featherWatermark] = await Promise.all([
      Promise.all([import("three"), import("three/addons/loaders/GLTFLoader.js")]),
      loadImageAsset(logo),
      loadImageAsset(featherWatermarkUrl),
    ]);

    const scene = new THREE.Scene();
    const camera = new THREE.OrthographicCamera(-8, 8, 5, -5, 0.1, 100);
    camera.position.set(0, 0, 22);
    camera.lookAt(0, 0, 0);

    const renderer = new THREE.WebGLRenderer({
      antialias: true,
      alpha: true,
      preserveDrawingBuffer: false,
      powerPreference: "high-performance",
    });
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

    function applyFinishUniforms(nextFinish, bundle) {
      bundle.ensureBackTextures();
      uniforms.tBase.value = bundle.tBase;
      uniforms.tTopo.value = bundle.tTopo;
      uniforms.tInk.value = bundle.tInk;
      uniforms.tMask.value = bundle.tMask;
      uniforms.tBackBase.value = bundle.tBackBase;
      uniforms.tBackInk.value = bundle.tBackInk;
      uniforms.tBackMask.value = bundle.tBackMask;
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
      invMat: new THREE.Matrix4(),
      applyFinishUniforms,
      getTextureBundle(card, nextFinish, releaseCount, avatar, releaseSpan) {
        const key = `${card.id}|${nextFinish.id}|${avatar ? "av" : "no"}|${card.first ? "f1" : "f0"}|${releaseSpan?.length || 0}`;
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
          { brandMark, featherWatermark, avatar },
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

    return engine;
  })().catch(() => null);

  return enginePromise;
}
