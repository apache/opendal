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

export const CARD_VERTEX = /* glsl */ `
varying vec2 vUv;
varying vec3 vNormal;

void main() {
  vUv = uv;
  vNormal = normalize(normalMatrix * normal);
  gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
}
`;

const SHARED_GLSL = /* glsl */ `
precision highp float;

varying vec2 vUv;
varying vec3 vNormal;

uniform float uTime;
uniform float uFoil;
uniform float uSparkle;
uniform float uDepth;
uniform float uBgDepth;
uniform float uTierMode;
uniform vec3 uView;
uniform vec3 uEdgeBase;
uniform vec3 uEdgeAccent;
uniform vec3 uLineGlow;
uniform vec3 uSparkleA;
uniform vec3 uSparkleB;

float hash(vec2 p) {
  return fract(sin(dot(p, vec2(127.1, 311.7))) * 43758.5453123);
}

float noise(vec2 p) {
  vec2 i = floor(p);
  vec2 f = fract(p);
  f = f * f * (3.0 - 2.0 * f);
  return mix(
    mix(hash(i), hash(i + vec2(1.0, 0.0)), f.x),
    mix(hash(i + vec2(0.0, 1.0)), hash(i + vec2(1.0, 1.0)), f.x),
    f.y
  );
}

vec3 spectrum(float t, float mode) {
  t = fract(t);
  if (mode < 0.5) {
    vec3 a = vec3(0.76, 0.83, 0.92);
    vec3 b = vec3(0.95, 0.97, 1.00);
    vec3 c = vec3(0.68, 0.76, 0.88);
    return t < 0.5 ? mix(a, b, t * 2.0) : mix(b, c, (t - 0.5) * 2.0);
  }
  if (mode < 1.5) {
    vec3 a = vec3(0.62, 0.80, 0.96);
    vec3 b = vec3(0.96, 0.98, 1.00);
    vec3 c = vec3(0.76, 0.82, 0.92);
    if (t < 0.35) return mix(a, b, t / 0.35);
    if (t < 0.70) return mix(b, c, (t - 0.35) / 0.35);
    return mix(c, a, (t - 0.70) / 0.30);
  }
  if (mode < 2.5) {
    vec3 steelDark = vec3(0.36, 0.42, 0.50);
    vec3 steelBright = vec3(0.84, 0.90, 0.97);
    vec3 steelBlue = vec3(0.54, 0.68, 0.86);
    if (t < 0.38) return mix(steelDark, steelBright, t / 0.38);
    if (t < 0.72) return mix(steelBright, steelBlue, (t - 0.38) / 0.34);
    return mix(steelBlue, steelDark, (t - 0.72) / 0.28);
  }
  vec3 bronze = vec3(0.60, 0.46, 0.22);
  vec3 gold = vec3(0.96, 0.84, 0.52);
  vec3 highlight = vec3(1.00, 0.95, 0.80);
  if (t < 0.38) return mix(bronze, gold, t / 0.38);
  if (t < 0.70) return mix(gold, highlight, (t - 0.38) / 0.32);
  return mix(highlight, bronze, (t - 0.70) / 0.30);
}

vec3 securitySealSheen(float t, float mode) {
  t = fract(t);
  vec3 c0 = vec3(0.95, 0.48, 0.68);
  vec3 c1 = vec3(0.96, 0.88, 0.52);
  vec3 c2 = vec3(0.42, 0.88, 0.84);
  vec3 c3 = vec3(0.46, 0.68, 0.98);
  vec3 prism = c3;
  if (t < 0.25) prism = mix(c0, c1, t * 4.0);
  else if (t < 0.50) prism = mix(c1, c2, (t - 0.25) * 4.0);
  else if (t < 0.75) prism = mix(c2, c3, (t - 0.50) * 4.0);
  else prism = mix(c3, c0, (t - 0.75) * 4.0);
  return mode >= 1.5 ? spectrum(t, mode) * 1.08 : prism;
}

vec3 overlayBlend(vec3 b, vec3 f) {
  return mix(2.0 * b * f, 1.0 - 2.0 * (1.0 - b) * (1.0 - f), step(vec3(0.5), b));
}

vec2 parallaxUv(vec2 p, float depth) {
  vec2 shift = (uView.xy / max(abs(uView.z), 0.38)) * depth * 0.048;
  float zoom = 1.0 - depth * 0.032;
  return (p - 0.5) * zoom + 0.5 - shift;
}

float holoWave(vec2 p) {
  vec2 a = p * vec2(1.45, 0.92) + uView.xy * 2.25;
  return 0.5 + 0.5 * sin((a.x * 0.848 - a.y * 0.530) * 6.28318 * 0.58 + 5.8 * noise(a * 1.65));
}

float voronoiStar(vec2 p, float density, float threshold, float phaseOffset) {
  vec2 q = p * vec2(density, density * 0.631);
  vec2 id = floor(q);
  vec2 f = fract(q);
  float first = 9.0;
  float second = 9.0;
  for (int y = -1; y <= 1; y++) {
    for (int x = -1; x <= 1; x++) {
      vec2 g = vec2(float(x), float(y));
      vec2 o = vec2(hash(id + g + phaseOffset), hash(id + g + 43.3 + phaseOffset));
      float d = length(g + o - f);
      if (d < first) {
        second = first;
        first = d;
      } else {
        second = min(second, d);
      }
    }
  }
  float edge = 1.0 - smoothstep(0.008, 0.036, second - first);
  float sparse = step(threshold, hash(id + 8.8 + phaseOffset));
  float twinkle = pow(
    0.5 + 0.5 * sin(uTime * 1.7 + hash(id + phaseOffset) * 32.0 + uView.x * 26.0 + uView.y * 20.0),
    6.5
  );
  return edge * sparse * twinkle;
}
`;

export const FRONT_FRAGMENT =
  SHARED_GLSL +
  /* glsl */ `
uniform sampler2D tBase;
uniform sampler2D tTopo;
uniform sampler2D tInk;
uniform sampler2D tMask;

void main() {
  vec2 uv = vUv;
  vec2 baseUv = clamp(parallaxUv(uv, uBgDepth), 0.002, 0.998);
  vec2 starUv = parallaxUv(uv, mix(uBgDepth, uDepth * 0.45, 0.45));
  vec2 topoUv = clamp(parallaxUv(uv, uDepth * 0.38), 0.002, 0.998);

  vec3 baseCol = texture2D(tBase, baseUv).rgb;
  vec4 topoTex = texture2D(tTopo, topoUv);
  vec4 inkTex = texture2D(tInk, uv);

  float lineMask = texture2D(tMask, topoUv).r;
  vec4 surfaceMask = texture2D(tMask, uv);
  float sealMask = surfaceMask.g;
  float chipMask = surfaceMask.b;
  float inkProtect = inkTex.a;

  float w = holoWave(uv);
  vec3 foilSpec = spectrum(w * 0.82 + noise(uv * 5.2) * 0.12, uTierMode);

  float sweepPhase = (uv.x * 0.84 + uv.y * 0.36 + uView.x * 1.75 + uView.y * 0.85) * 6.28318;
  float broadSweep = pow(max(0.0, sin(sweepPhase)), 7.0);
  float sharpSweep = pow(max(0.0, sin(sweepPhase + 0.18)), 16.0);

  float baseFoilAmt = uFoil * (uTierMode < 0.5 ? 0.08 : (uTierMode < 1.5 ? 0.16 : 0.28));
  vec3 col = mix(baseCol, overlayBlend(baseCol, foilSpec), baseFoilAmt);
  col = mix(col, topoTex.rgb, topoTex.a);

  col += foilSpec * broadSweep * uFoil * (uTierMode < 1.5 ? 0.14 : 0.22);

  vec3 lineColor = mix(uLineGlow, foilSpec, uTierMode < 1.5 ? 0.32 : 0.62);
  float lineHit = min(1.05, lineMask * (0.14 + sharpSweep * 0.92 + broadSweep * 0.34));
  col += lineColor * lineHit * (0.22 + uFoil * 0.58) * (1.0 - inkProtect * 0.42);

  float sp1 = voronoiStar(starUv, 108.0, 0.895, 0.0);
  float sp2 = voronoiStar(starUv + vec2(0.017, -0.011), 148.0, 0.925, 19.7);
  float quietZone = (1.0 - inkProtect * 0.82) * (1.0 - chipMask * 0.9);
  vec3 stars = (uSparkleA * sp1 + uSparkleB * sp2 * (uTierMode > 2.5 ? 0.95 : 0.45)) * uSparkle * quietZone;
  col += stars * 0.88;

  col = mix(col, inkTex.rgb, inkTex.a);

  if (chipMask > 0.05) {
    float chipAniso = pow(max(0.0, sin((uv.x * 1.4 - uv.y * 0.6 + uView.x * 2.4 + uView.y * 1.3) * 6.28318)), 10.0);
    float chipEdge = pow(max(0.0, 1.0 - abs(uView.z)), 1.6);
    vec3 chipHighlight = mix(vec3(1.0, 0.98, 0.94), uLineGlow, 0.45);
    col += chipHighlight * chipMask * (chipAniso * 0.34 + chipEdge * 0.14);
  }

  if (sealMask > 0.05) {
    float grating = sin((uv.x * 64.0 + uv.y * 46.0) + uView.x * 18.0 - uView.y * 13.0) * 0.5 + 0.5;
    vec3 sealHolo = securitySealSheen(w * 1.15 + grating * 0.32 + uView.x * 0.85, uTierMode);
    float sealSpec = pow(max(0.0, sin(sweepPhase * 1.3 + 0.8)), 5.0);
    float sealLuma = dot(inkTex.rgb, vec3(0.299, 0.587, 0.114));
    vec3 sealBody = mix(sealHolo * 0.70, sealHolo * 1.04 + vec3(0.14), sealSpec) * mix(0.45, 1.0, sealLuma);
    col = mix(col, sealBody, sealMask * 0.84);
  }

  float ndotv = clamp(abs(uView.z), 0.25, 1.0);
  col *= mix(0.76, 1.04, ndotv);
  float rimFresnel = pow(1.0 - ndotv, 2.8);
  col += mix(uEdgeAccent, foilSpec, 0.4) * rimFresnel * 0.16;

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`;

export const BACK_FRAGMENT =
  SHARED_GLSL +
  /* glsl */ `
uniform sampler2D tBackBase;
uniform sampler2D tBackInk;
uniform sampler2D tBackMask;

void main() {
  vec2 uv = vUv;
  vec2 backShift = (vec2(-uView.x, uView.y) / max(abs(uView.z), 0.38)) * (uBgDepth * 0.65) * 0.048;
  float zoom = 1.0 - (uBgDepth * 0.65) * 0.032;
  vec2 baseUv = clamp((uv - 0.5) * zoom + 0.5 - backShift, 0.002, 0.998);

  vec3 baseCol = texture2D(tBackBase, baseUv).rgb;
  vec4 inkTex = texture2D(tBackInk, uv);
  vec4 bMask = texture2D(tBackMask, uv);
  float emblemMask = bMask.r;
  float stripeMask = bMask.g;
  float goldRimMask = bMask.b;

  float w = holoWave(uv);
  vec3 foilSpec = spectrum(w * 0.85, uTierMode);
  float sweepPhase = (uv.x * 0.78 - uv.y * 0.32 - uView.x * 1.85 + uView.y * 0.95) * 6.28318;
  float broadSweep = pow(max(0.0, sin(sweepPhase)), 7.0);
  float sharpSweep = pow(max(0.0, sin(sweepPhase + 0.2)), 14.0);

  vec3 col = mix(baseCol, overlayBlend(baseCol, foilSpec), uFoil * 0.14);

  float sp = voronoiStar(baseUv, 118.0, 0.915, 7.4);
  col += uSparkleA * sp * uSparkle * 0.45 * (1.0 - inkTex.a * 0.75);

  col = mix(col, inkTex.rgb, inkTex.a);

  vec3 emblemSheen = mix(uLineGlow, foilSpec, uTierMode < 1.5 ? 0.28 : 0.62);
  col += emblemSheen * emblemMask * (0.08 + sharpSweep * 0.55 + broadSweep * 0.24) * (0.45 + uFoil * 0.65);

  if (goldRimMask > 0.04) {
    float goldSweep = pow(max(0.0, sin((uv.x * 1.15 + uv.y * 0.55 - uView.x * 2.2 + uView.y * 1.1) * 6.28318)), 9.0);
    vec3 goldTint = mix(vec3(1.0, 0.86, 0.46), vec3(1.0, 0.96, 0.78), goldSweep);
    col += goldTint * goldRimMask * (0.18 + goldSweep * 0.72 + broadSweep * 0.22);
  }

  col += uLineGlow * stripeMask * broadSweep * 0.28;

  float ndotv = clamp(abs(uView.z), 0.25, 1.0);
  col *= mix(0.76, 1.04, ndotv);

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`;

export const EDGE_FRAGMENT =
  SHARED_GLSL +
  /* glsl */ `
void main() {
  vec3 lightDir = normalize(vec3(-0.42, 0.55, 0.72));
  vec3 viewDir = vec3(0.0, 0.0, 1.0);
  vec3 halfDir = normalize(lightDir + viewDir);
  vec3 n = normalize(vNormal);

  float diff = 0.42 + 0.58 * max(dot(n, lightDir), 0.0);
  float spec = pow(max(dot(n, halfDir), 0.0), 28.0);
  vec3 holo = spectrum(holoWave(vUv * vec2(3.5, 1.0)), uTierMode);

  vec3 col = mix(uEdgeBase, holo, uFoil * (uTierMode > 1.5 ? 0.55 : 0.22)) * diff;
  col += mix(uEdgeAccent, holo, 0.35) * spec * 0.72;

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`;
