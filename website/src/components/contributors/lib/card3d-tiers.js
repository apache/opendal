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

// Four-tier metallic material system for OpenDAL contributor cards.

export const TIERS = {
  standard: {
    id: "standard",
    label: "STANDARD TITANIUM",
    shaderMode: 0,
    defaults: { foil: 0.24, sparkle: 0.0, depth: 0.45, bgDepth: 0.22 },
    palette: {
      bg: "#d5dce3",
      surface: "#e4e9ef",
      surface2: "#f3f6f9",
      inset: "#c3ccd6",
      fg: "#202934",
      strong: "#0f151d",
      muted: "#445160",
      subtle: "#576574",
      border: "#a5b1be",
      borderStrong: "#6e7c8b",
      bar: "#151d27",
      accent: "#2156cb",
      line: "54, 70, 88",
      guilloche: "rgba(42, 58, 76, 0.26)",
      etch: "rgba(255, 255, 255, 0.92)",
      grid: "rgba(47, 65, 85, 0.065)",
      brush: "rgba(255, 255, 255, 0.16)",
      chipMetalA: "#e8edf2",
      chipMetalB: "#b8c3cf",
      chipLine: "#5a6776",
      falloff: 0.08,
      edgeBase: [0.68, 0.72, 0.77],
      edgeAccent: [0.85, 0.9, 0.96],
      lineGlow: [0.76, 0.86, 1.0],
      sparkleA: [0.78, 0.88, 1.0],
      sparkleB: [0.95, 0.98, 1.0],
    },
  },
  silver: {
    id: "silver",
    label: "SILVER PLATINUM",
    shaderMode: 1,
    defaults: { foil: 0.52, sparkle: 0.28, depth: 0.74, bgDepth: 0.36 },
    palette: {
      bg: "#cfd7e1",
      surface: "#e6ecf3",
      surface2: "#f9fbfd",
      inset: "#bcc7d4",
      fg: "#1c2530",
      strong: "#0b1118",
      muted: "#3b4858",
      subtle: "#4b596a",
      border: "#98a7b8",
      borderStrong: "#657485",
      bar: "#131b25",
      accent: "#1f5ae0",
      line: "46, 65, 92",
      guilloche: "rgba(38, 60, 88, 0.34)",
      etch: "rgba(255, 255, 255, 0.95)",
      grid: "rgba(40, 62, 92, 0.075)",
      brush: "rgba(255, 255, 255, 0.24)",
      chipMetalA: "#f2f6fa",
      chipMetalB: "#aebbc9",
      chipLine: "#4b5a6c",
      falloff: 0.11,
      edgeBase: [0.76, 0.81, 0.87],
      edgeAccent: [0.72, 0.88, 1.0],
      lineGlow: [0.72, 0.9, 1.0],
      sparkleA: [0.75, 0.92, 1.0],
      sparkleB: [1.0, 0.96, 0.92],
    },
  },
  obsidian: {
    id: "obsidian",
    label: "OBSIDIAN STEEL",
    shaderMode: 2,
    defaults: { foil: 0.76, sparkle: 0.54, depth: 0.96, bgDepth: 0.46 },
    palette: {
      bg: "#090c10",
      surface: "#11161e",
      surface2: "#18202b",
      inset: "#05070a",
      fg: "#e5eaf0",
      strong: "#f8fafc",
      muted: "#9aa7b5",
      subtle: "#73808e",
      border: "#252e3a",
      borderStrong: "#3b4756",
      bar: "#f6f8fa",
      accent: "#85a9ff",
      line: "220, 230, 242",
      guilloche: "rgba(182, 200, 224, 0.28)",
      etch: "rgba(0, 0, 0, 0.9)",
      grid: "rgba(255, 255, 255, 0.055)",
      brush: "rgba(255, 255, 255, 0.07)",
      chipMetalA: "#dce3ec",
      chipMetalB: "#7d8999",
      chipLine: "#1a222d",
      falloff: 0.36,
      edgeBase: [0.22, 0.26, 0.32],
      edgeAccent: [0.76, 0.84, 0.94],
      lineGlow: [0.84, 0.9, 0.98],
      sparkleA: [0.86, 0.91, 0.98],
      sparkleB: [0.68, 0.8, 0.96],
    },
  },
  founder: {
    id: "founder",
    label: "FOUNDER BLACK-GOLD",
    shaderMode: 3,
    defaults: { foil: 0.88, sparkle: 0.72, depth: 1.12, bgDepth: 0.54 },
    palette: {
      bg: "#07080b",
      surface: "#101216",
      surface2: "#181a1f",
      inset: "#040507",
      fg: "#f0e7d8",
      strong: "#fbf5ea",
      muted: "#b5a68e",
      subtle: "#867963",
      border: "#362e23",
      borderStrong: "#6d5b3e",
      bar: "#e8ca8c",
      accent: "#e5c176",
      line: "238, 208, 146",
      guilloche: "rgba(229, 193, 118, 0.34)",
      etch: "rgba(0, 0, 0, 0.94)",
      grid: "rgba(232, 202, 140, 0.055)",
      brush: "rgba(238, 212, 158, 0.075)",
      chipMetalA: "#f4dfaa",
      chipMetalB: "#a8833e",
      chipLine: "#2a2011",
      falloff: 0.42,
      edgeBase: [0.56, 0.43, 0.2],
      edgeAccent: [1.0, 0.9, 0.64],
      lineGlow: [1.0, 0.91, 0.66],
      sparkleA: [1.0, 0.89, 0.6],
      sparkleB: [0.96, 0.94, 0.88],
    },
  },
};

export function inferTier(card) {
  if (!card) return "standard";
  if (card.no <= 50 || (card.rk === "polymath" && (card.n || 0) >= 25)) return "founder";
  if ((card.n || 0) >= 15 || (card.c || 0) >= 60) return "obsidian";
  if ((card.n || 0) >= 4 || (card.c || 0) >= 12) return "silver";
  return "standard";
}
