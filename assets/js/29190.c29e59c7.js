"use strict";(self.webpackChunkopendal_website=self.webpackChunkopendal_website||[]).push([["29190"],{75237(e,t,a){a.d(t,{getOrCreateCard3DEngine:()=>d,CARD_H:()=>6.31,CARD_W:()=>10});var o=a(46231);function l(e,t,a,o){let l=.5*t,r=.5*a,i=new e.Shape;return i.moveTo(-l+o,-r),i.lineTo(l-o,-r),i.quadraticCurveTo(l,-r,l,-r+o),i.lineTo(l,r-o),i.quadraticCurveTo(l,r,l-o,r),i.lineTo(-l+o,r),i.quadraticCurveTo(-l,r,-l,r-o),i.lineTo(-l,-r+o),i.quadraticCurveTo(-l,-r,-l+o,-r),i}async function r(e,t,a,o){if(o)try{let e=await new t().loadAsync(o),l=!1;if(e.scene.traverse(e=>{if(!e.isMesh)return;let t=e.material?.name||e.name;"web_front"===t?(e.material=a.front,l=!0):"web_back"===t?e.material=a.back:e.material=a.edge}),l)return{group:e.scene,source:o}}catch{}return function(e,t){let a=new e.Group;a.name="OpenDALCardProcedural";let o=l(e,9.884,6.194,.262),r=new e.ExtrudeGeometry(o,{depth:.008999999999999994,bevelEnabled:!0,bevelSegments:10,steps:1,bevelSize:.058,bevelThickness:.058,curveSegments:24});r.translate(0,0,-.004499999999999997),r.computeVertexNormals();let i=r.attributes.position,n=r.attributes.uv;for(let e=0;e<i.count;e++){let t=Math.atan2(i.getY(e),i.getX(e))/(2*Math.PI)+.5;n.setXY(e,t,i.getZ(e)/.125+.5)}n.needsUpdate=!0,a.add(new e.Mesh(r,t.edge));let s=l(e,9.89328,6.31-.10672000000000001,.26664),u=new e.ShapeGeometry(s,24),c=u.attributes.position,v=u.attributes.uv;for(let e=0;e<c.count;e++)v.setXY(e,c.getX(e)/10+.5,c.getY(e)/6.31+.5);v.needsUpdate=!0,u.translate(0,0,.0637),a.add(new e.Mesh(u,t.front));let p=new e.ShapeGeometry(s,24),f=p.attributes.position,d=p.attributes.uv;for(let e=0;e<f.count;e++)d.setXY(e,f.getX(e)/10+.5,f.getY(e)/6.31+.5);return d.needsUpdate=!0,p.rotateY(Math.PI),p.computeVertexNormals(),p.translate(0,0,-.0637),a.add(new e.Mesh(p,t.back)),{group:a,source:"procedural-bevel"}}(e,a)}let i=`
varying vec2 vUv;
varying vec3 vNormal;

void main() {
  vUv = uv;
  vNormal = normalize(normalMatrix * normal);
  gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
}
`,n=`
precision highp float;

varying vec2 vUv;
varying vec3 vNormal;

uniform float uTime;
uniform float uFoil;
uniform float uSparkle;
uniform float uDepth;
uniform float uBgDepth;
uniform float uTierMode; // 0 = Light Brushed Platinum, 1 = Dark Forged Obsidian Steel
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

// Pure forged metallic luster (zero neon rainbow halo)
vec3 metalSpectrum(float t, float mode) {
  t = fract(t);
  if (mode < 0.5) {
    // Light Brushed Platinum: satin silver -> white platinum -> subtle OpenDAL ice-blue
    vec3 a = vec3(0.68, 0.80, 0.94);
    vec3 b = vec3(0.96, 0.98, 1.00);
    vec3 c = vec3(0.76, 0.82, 0.90);
    if (t < 0.36) return mix(a, b, t / 0.36);
    if (t < 0.70) return mix(b, c, (t - 0.36) / 0.34);
    return mix(c, a, (t - 0.70) / 0.30);
  }
  // Dark Forged Obsidian Steel: brushed gunmetal -> bright cold titanium -> OpenDAL steel-blue
  vec3 steelDark = vec3(0.36, 0.42, 0.50);
  vec3 steelBright = vec3(0.84, 0.90, 0.98);
  vec3 steelBlue = vec3(0.54, 0.68, 0.86);
  if (t < 0.38) return mix(steelDark, steelBright, t / 0.38);
  if (t < 0.72) return mix(steelBright, steelBlue, (t - 0.38) / 0.34);
  return mix(steelBlue, steelDark, (t - 0.72) / 0.28);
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
`,s=n+`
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
  float inkProtect = inkTex.a;

  float w = holoWave(uv);
  vec3 foilSpec = metalSpectrum(w * 0.82 + noise(uv * 5.2) * 0.12, uTierMode);

  float sweepPhase = (uv.x * 0.84 + uv.y * 0.36 + 0.34 + uView.x * 1.75 + uView.y * 0.85) * 6.28318;
  float broadSweep = pow(max(0.0, sin(sweepPhase)), 7.0);
  float sharpSweep = pow(max(0.0, sin(sweepPhase + 0.18)), 16.0);

  float baseFoilAmt = uFoil * (uTierMode < 0.5 ? 0.14 : 0.24);
  vec3 col = mix(baseCol, overlayBlend(baseCol, foilSpec), baseFoilAmt);
  col = mix(col, topoTex.rgb, topoTex.a);

  col += foilSpec * broadSweep * uFoil * (uTierMode < 0.5 ? 0.12 : 0.20);

  vec3 lineColor = mix(uLineGlow, foilSpec, 0.45);
  float lineHit = min(1.05, lineMask * (0.14 + sharpSweep * 0.88 + broadSweep * 0.32));
  col += lineColor * lineHit * (0.20 + uFoil * 0.52) * (1.0 - inkProtect * 0.42);

  float sp1 = voronoiStar(starUv, 108.0, 0.90, 0.0);
  float sp2 = voronoiStar(starUv + vec2(0.017, -0.011), 148.0, 0.93, 19.7);
  float quietZone = 1.0 - inkProtect * 0.84;
  vec3 stars = (uSparkleA * sp1 + uSparkleB * sp2 * 0.45) * uSparkle * quietZone;
  col += stars * 0.82;

  col = mix(col, inkTex.rgb, inkTex.a);

  float ndotv = clamp(abs(uView.z), 0.25, 1.0);
  col *= mix(0.78, 1.03, ndotv);
  float rimFresnel = pow(1.0 - ndotv, 2.8);
  col += mix(uEdgeAccent, foilSpec, 0.35) * rimFresnel * 0.14;

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`,u=n+`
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
  float lineMask = bMask.r;      // Faint mirrored terrain/engraving + hairline
  float stripeMask = bMask.g;    // Release barcode magnetic bars
  float watermarkMask = bMask.b; // Subtle monochrome etched ASF feather watermark

  float w = holoWave(uv);
  vec3 foilSpec = metalSpectrum(w * 0.85, uTierMode);
  float sweepPhase = (uv.x * 0.78 - uv.y * 0.32 - uView.x * 1.85 + uView.y * 0.95) * 6.28318;
  float broadSweep = pow(max(0.0, sin(sweepPhase)), 7.0);
  float sharpSweep = pow(max(0.0, sin(sweepPhase + 0.2)), 14.0);

  vec3 col = mix(baseCol, overlayBlend(baseCol, foilSpec), uFoil * 0.12);
  col += foilSpec * broadSweep * uFoil * 0.10;
  col += uLineGlow * lineMask * (0.06 + sharpSweep * 0.36 + broadSweep * 0.16) * (0.35 + uFoil * 0.45);
  col += foilSpec * watermarkMask * (0.03 + sharpSweep * 0.20 + broadSweep * 0.08) * (1.0 - inkTex.a * 0.9);

  float sp = voronoiStar(baseUv, 118.0, 0.92, 7.4);
  col += uSparkleA * sp * uSparkle * 0.36 * (1.0 - inkTex.a * 0.85);

  col = mix(col, inkTex.rgb, inkTex.a);
  col += uLineGlow * stripeMask * broadSweep * 0.28;

  float ndotv = clamp(abs(uView.z), 0.25, 1.0);
  col *= mix(0.78, 1.03, ndotv);

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`,c=n+`
void main() {
  // Smooth rounded half-cylinder metallic rim with soft anisotropic highlight
  vec3 lightDir = normalize(vec3(-0.38, 0.56, 0.74));
  vec3 viewDir = vec3(0.0, 0.0, 1.0);
  vec3 halfDir = normalize(lightDir + viewDir);
  vec3 n = normalize(vNormal);

  float diff = 0.44 + 0.56 * max(dot(n, lightDir), 0.0);
  float spec = pow(max(dot(n, halfDir), 0.0), 36.0);
  float rimSheen = pow(1.0 - abs(dot(n, viewDir)), 2.2);
  vec3 metal = metalSpectrum(holoWave(vUv * vec2(2.4, 1.0)), uTierMode);

  vec3 col = mix(uEdgeBase, metal, uFoil * 0.34) * diff;
  col += mix(uEdgeAccent, metal, 0.25) * (spec * 0.75 + rimSheen * 0.18);

  gl_FragColor = vec4(col, 1.0);
  #include <tonemapping_fragment>
  #include <colorspace_fragment>
}
`;var v=a(41952);let p=null,f=new Map;function d({glbUrl:e,logo:t,featherWatermarkUrl:l}){return"u"<typeof window?Promise.resolve(null):p||(p=(async()=>{let n,p;if(!function(){try{let e=document.createElement("canvas").getContext("webgl2");return e?.getExtension("WEBGL_lose_context")?.loseContext(),!!e}catch{return!1}}())return null;let[[d,{GLTFLoader:m}],h,w]=await Promise.all([Promise.all([Promise.all([a.e("87285"),a.e("79028")]).then(a.bind(a,56063)),Promise.all([a.e("87285"),a.e("98026")]).then(a.bind(a,93937))]),(0,v.ux)(t),(0,v.ux)(l)]),g=new d.Scene,k=new d.OrthographicCamera(-8,8,5,-5,.1,100);k.position.set(0,0,22),k.lookAt(0,0,0);let x=new d.WebGLRenderer({antialias:!0,alpha:!0,preserveDrawingBuffer:!1,powerPreference:"high-performance"});x.setPixelRatio(Math.min(window.devicePixelRatio||1,2)),x.toneMapping=d.ACESFilmicToneMapping,x.toneMappingExposure=1.05,x.setClearColor(0,0),x.setSize(window.innerWidth||1280,window.innerHeight||720,!1);let b=(n=new Uint8Array([0,0,0,0]),(p=new d.DataTexture(n,1,1)).needsUpdate=!0,p),S=(0,o.t)(),B={uTime:{value:0},uFoil:{value:S.defaults.foil},uSparkle:{value:S.defaults.sparkle},uDepth:{value:S.defaults.depth},uBgDepth:{value:S.defaults.bgDepth},uTierMode:{value:S.shaderMode},uView:{value:new d.Vector3(0,0,1)},uEdgeBase:{value:new d.Color(...S.palette.edgeBase)},uEdgeAccent:{value:new d.Color(...S.palette.edgeAccent)},uLineGlow:{value:new d.Color(...S.palette.lineGlow)},uSparkleA:{value:new d.Color(...S.palette.sparkleA)},uSparkleB:{value:new d.Color(...S.palette.sparkleB)},tBase:{value:b},tTopo:{value:b},tInk:{value:b},tMask:{value:b},tBackBase:{value:b},tBackInk:{value:b},tBackMask:{value:b}},M={front:new d.ShaderMaterial({uniforms:B,vertexShader:i,fragmentShader:s,side:d.FrontSide}),back:new d.ShaderMaterial({uniforms:B,vertexShader:i,fragmentShader:u,side:d.FrontSide}),edge:new d.ShaderMaterial({uniforms:B,vertexShader:i,fragmentShader:c,side:d.FrontSide})},{group:D}=await r(d,m,M,e),T=new d.Group;return T.add(D),g.add(T),{THREE:d,scene:g,camera:k,renderer:x,root:T,uniforms:B,invMat:new d.Matrix4,applyFinishUniforms:function(e,t){t.ensureBackTextures(),B.tBase.value=t.tBase,B.tTopo.value=t.tTopo,B.tInk.value=t.tInk,B.tMask.value=t.tMask,B.tBackBase.value=t.tBackBase,B.tBackInk.value=t.tBackInk,B.tBackMask.value=t.tBackMask,B.uFoil.value=e.defaults.foil,B.uSparkle.value=e.defaults.sparkle,B.uDepth.value=e.defaults.depth,B.uBgDepth.value=e.defaults.bgDepth,B.uTierMode.value=e.shaderMode,B.uEdgeBase.value.setRGB(...e.palette.edgeBase),B.uEdgeAccent.value.setRGB(...e.palette.edgeAccent),B.uLineGlow.value.setRGB(...e.palette.lineGlow),B.uSparkleA.value.setRGB(...e.palette.sparkleA),B.uSparkleB.value.setRGB(...e.palette.sparkleB)},getTextureBundle(e,t,a,o,l){let r=`${e.id}|${t.id}|${o?"av":"no"}|${e.first?"f1":"f0"}|${l?.length||0}`;if(f.has(r)){let e=f.get(r);return f.delete(r),f.set(r,e),e}let i=(0,v.dC)(d,e,t,a,{brandMark:h,featherWatermark:w,avatar:o},l);for(f.set(r,i);f.size>4;){let e=f.keys().next().value,t=f.get(e);f.delete(e),t?.dispose()}return i}}})().catch(()=>null))}}}]);