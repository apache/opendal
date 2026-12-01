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

export const CARD_W = 10.0;
export const CARD_H = 6.31;
export const CORNER_R = 0.32;
export const THICKNESS = 0.125;

function createRoundedRectShape(THREE, w, h, r) {
  const hw = w * 0.5;
  const hh = h * 0.5;
  const s = new THREE.Shape();
  s.moveTo(-hw + r, -hh);
  s.lineTo(hw - r, -hh);
  s.quadraticCurveTo(hw, -hh, hw, -hh + r);
  s.lineTo(hw, hh - r);
  s.quadraticCurveTo(hw, hh, hw - r, hh);
  s.lineTo(-hw + r, hh);
  s.quadraticCurveTo(-hw, hh, -hw, hh - r);
  s.lineTo(-hw, -hh + r);
  s.quadraticCurveTo(-hw, -hh, -hw + r, -hh);
  return s;
}

function buildProceduralBeveledCard(THREE, materials) {
  const group = new THREE.Group();
  group.name = "OpenDALCardProcedural";

  const bevelSize = 0.058;
  const bevelThickness = 0.058;
  const bodyDepth = Math.max(0.008, THICKNESS - bevelThickness * 2);
  const rimShape = createRoundedRectShape(
    THREE,
    CARD_W - bevelSize * 2,
    CARD_H - bevelSize * 2,
    Math.max(0.05, CORNER_R - bevelSize)
  );
  const bodyGeo = new THREE.ExtrudeGeometry(rimShape, {
    depth: bodyDepth,
    bevelEnabled: true,
    bevelSegments: 10,
    steps: 1,
    bevelSize,
    bevelThickness,
    curveSegments: 24,
  });
  bodyGeo.translate(0, 0, -bodyDepth * 0.5);
  bodyGeo.computeVertexNormals();

  const pos = bodyGeo.attributes.position;
  const uv = bodyGeo.attributes.uv;
  for (let i = 0; i < pos.count; i++) {
    const ang = Math.atan2(pos.getY(i), pos.getX(i)) / (Math.PI * 2) + 0.5;
    uv.setXY(i, ang, pos.getZ(i) / THICKNESS + 0.5);
  }
  uv.needsUpdate = true;
  group.add(new THREE.Mesh(bodyGeo, materials.edge));

  const faceInset = bevelSize * 0.92;
  const faceShape = createRoundedRectShape(
    THREE,
    CARD_W - faceInset * 2,
    CARD_H - faceInset * 2,
    Math.max(0.05, CORNER_R - faceInset)
  );

  const frontGeo = new THREE.ShapeGeometry(faceShape, 24);
  const fPos = frontGeo.attributes.position;
  const fUv = frontGeo.attributes.uv;
  for (let i = 0; i < fPos.count; i++) {
    fUv.setXY(i, fPos.getX(i) / CARD_W + 0.5, fPos.getY(i) / CARD_H + 0.5);
  }
  fUv.needsUpdate = true;
  frontGeo.translate(0, 0, THICKNESS * 0.5 + 0.0012);
  group.add(new THREE.Mesh(frontGeo, materials.front));

  const backGeo = new THREE.ShapeGeometry(faceShape, 24);
  const bPos = backGeo.attributes.position;
  const bUv = backGeo.attributes.uv;
  for (let i = 0; i < bPos.count; i++) {
    bUv.setXY(i, bPos.getX(i) / CARD_W + 0.5, bPos.getY(i) / CARD_H + 0.5);
  }
  bUv.needsUpdate = true;
  backGeo.rotateY(Math.PI);
  backGeo.computeVertexNormals();
  backGeo.translate(0, 0, -THICKNESS * 0.5 - 0.0012);
  group.add(new THREE.Mesh(backGeo, materials.back));

  return { group, source: "procedural-bevel" };
}

export async function loadOrBuildCardMesh(THREE, GLTFLoader, materials, glbUrl) {
  try {
    const res = await fetch(glbUrl, { method: "HEAD" });
    if (res.ok) {
      const gltf = await new GLTFLoader().loadAsync(glbUrl);
      let hasFront = false;
      gltf.scene.traverse((ob) => {
        if (!ob.isMesh) return;
        const role = ob.material?.name || ob.name;
        if (role === "web_front") {
          ob.material = materials.front;
          hasFront = true;
        } else if (role === "web_back") {
          ob.material = materials.back;
        } else {
          ob.material = materials.edge;
        }
      });
      if (hasFront) return { group: gltf.scene, source: glbUrl };
    }
  } catch {
    // Fall back cleanly to procedural beveled geometry
  }
  return buildProceduralBeveledCard(THREE, materials);
}
