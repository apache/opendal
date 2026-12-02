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

// Equal finish for every contributor, following only the visitor's site theme
// (Light = Brushed Platinum Silver, Dark = Forged Obsidian Steel).

export const FINISHES = {
  light: {
    id: "light",
    mode: "light",
    shaderMode: 0, // Brushed platinum silver + precise-blue accent
    defaults: { foil: 0.46, sparkle: 0.22, depth: 0.72, bgDepth: 0.34 },
    palette: {
      bg: "#d0d8e2",
      surface: "#e6ecf3",
      surface2: "#f8fafc",
      inset: "#c0cad6",
      fg: "#1e2733",
      strong: "#0d131a",
      muted: "#3d4a5a",
      subtle: "#4d5b6c",
      border: "#9faebd",
      borderStrong: "#6e7d8e",
      bar: "#151e28",
      accent: "#2156cb",
      line: "48, 66, 90",
      hairline: "rgba(42, 60, 84, 0.30)",
      etch: "rgba(255, 255, 255, 0.94)",
      grid: "rgba(42, 62, 88, 0.072)",
      brush: "rgba(255, 255, 255, 0.22)",
      falloff: 0.09,
      edgeBase: [0.74, 0.79, 0.85],
      edgeAccent: [0.84, 0.92, 1.0],
      lineGlow: [0.74, 0.88, 1.0],
      sparkleA: [0.78, 0.90, 1.0],
      sparkleB: [0.96, 0.98, 1.0],
    },
  },
  dark: {
    id: "dark",
    mode: "dark",
    shaderMode: 1, // Forged obsidian cold steel + precise-blue accent (pure metallic luster, zero rainbow halo)
    defaults: { foil: 0.72, sparkle: 0.48, depth: 0.92, bgDepth: 0.44 },
    palette: {
      bg: "#090c10",
      surface: "#11161d",
      surface2: "#18202a",
      inset: "#05070a",
      fg: "#e6ebf1",
      strong: "#f8fafc",
      muted: "#9aa7b5",
      subtle: "#768392",
      border: "#252e3a",
      borderStrong: "#3a4654",
      bar: "#f6f8fa",
      accent: "#85a9ff",
      line: "222, 232, 244",
      hairline: "rgba(182, 200, 224, 0.28)",
      etch: "rgba(0, 0, 0, 0.9)",
      grid: "rgba(255, 255, 255, 0.052)",
      brush: "rgba(255, 255, 255, 0.068)",
      falloff: 0.36,
      edgeBase: [0.22, 0.26, 0.32],
      edgeAccent: [0.76, 0.85, 0.96],
      lineGlow: [0.84, 0.91, 0.99],
      sparkleA: [0.86, 0.91, 0.98],
      sparkleB: [0.68, 0.80, 0.96],
    },
  },
};

export function getThemeFinish() {
  if (typeof document !== "undefined" && document.documentElement.dataset.theme === "dark") {
    return FINISHES.dark;
  }
  return FINISHES.light;
}
