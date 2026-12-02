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

import React, { useEffect, useRef, useState } from "react";
import { useHistory } from "@docusaurus/router";
import useBaseUrl from "@docusaurus/useBaseUrl";
import useIsomorphicLayoutEffect from "@docusaurus/useIsomorphicLayoutEffect";
import { W, H } from "./lib/card";
import { getThemeFinish } from "./lib/card3d-tiers";
import {
  blitStaticFront,
  getCachedStaticFront,
  getOrCreateCard3DEngine,
  isWebGLUnavailable,
  scheduleStaticFrontRender,
} from "./lib/card3d-engine";
import { drawRackFrontInto, loadImageAsset } from "./lib/card3d-textures";
import { no4 } from "./text";
import styles from "./directory.module.css";

const clamp = (n, low, high) => Math.max(low, Math.min(high, n));
const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;

function CardFace({ person, open, settled, pictures, logo, glbUrl, featherWatermarkUrl, releaseCount }) {
  const canvasRef = useRef(null);
  const openRef = useRef(open);
  openRef.current = open;
  const paintedKeyRef = useRef("");
  const [painted, setPainted] = useState(false);

  useEffect(() => {
    let active = true;
    let cancelQueued = null;
    let state = null;

    const markPainted = (finishId) => {
      paintedKeyRef.current = `${person.id}|${finishId}`;
      setPainted(true);
    };

    const enqueueRender = (priority) => {
      cancelQueued?.();
      cancelQueued = scheduleStaticFrontRender(priority, () => {
        if (!active || !canvasRef.current || !state) return;
        const finish = getThemeFinish();
        if (paintedKeyRef.current === `${person.id}|${finish.id}`) return;
        if (state.engine) {
          if (state.engine.renderStaticFrontInto(canvasRef.current, person, finish, releaseCount, state.avatar)) {
            markPainted(finish.id);
            return;
          }
          // One-frame retry if previous profile route's 3D stage is still unmounting
          cancelQueued = scheduleStaticFrontRender(priority, () => {
            if (!active || !canvasRef.current || !state) return;
            const retryFinish = getThemeFinish();
            if (
              state.engine?.renderStaticFrontInto(
                canvasRef.current,
                person,
                retryFinish,
                releaseCount,
                state.avatar
              )
            ) {
              markPainted(retryFinish.id);
              return;
            }
            drawRackFrontInto(
              canvasRef.current,
              person,
              retryFinish,
              releaseCount,
              { brandMark: state.brandMark, avatar: state.avatar },
              1.0
            );
            markPainted(retryFinish.id);
          });
          return;
        }
        drawRackFrontInto(
          canvasRef.current,
          person,
          finish,
          releaseCount,
          { brandMark: state.brandMark, avatar: state.avatar },
          1.0
        );
        markPainted(finish.id);
      });
    };

    const loadAndRender = async (priority) => {
      if (!state) {
        const wantWebGL = !isWebGLUnavailable();
        const [engine, avatar, brandMark] = await Promise.all([
          wantWebGL ? getOrCreateCard3DEngine({ glbUrl, logo, featherWatermarkUrl }) : Promise.resolve(null),
          loadImageAsset(person.pic ? pictures + person.pic : ""),
          wantWebGL ? Promise.resolve(null) : loadImageAsset(logo),
        ]);
        if (!active) return;
        const fallbackBrand = engine ? engine.staticAssets.brandMark : brandMark || (await loadImageAsset(logo));
        if (!active) return;
        state = { engine, avatar, brandMark: fallbackBrand };
      }
      enqueueRender(priority);
    };

    const currentFinishId = getThemeFinish().id;
    if (paintedKeyRef.current !== `${person.id}|${currentFinishId}`) {
      // Instant synchronous cache hit when revisiting a card in the same theme (zero async work!)
      const cached =
        getCachedStaticFront(person.id, currentFinishId, Boolean(person.pic)) ||
        getCachedStaticFront(person.id, currentFinishId, false);
      if (cached && canvasRef.current) {
        blitStaticFront(canvasRef.current, cached);
        markPainted(currentFinishId);
      } else if (settled) {
        loadAndRender(openRef.current ? 0 : 1);
      }
    }

    const themeObs = new MutationObserver(() => {
      const nextFinishId = getThemeFinish().id;
      if (paintedKeyRef.current === `${person.id}|${nextFinishId}`) return;
      const nextCached =
        getCachedStaticFront(person.id, nextFinishId, Boolean(person.pic)) ||
        getCachedStaticFront(person.id, nextFinishId, false);
      if (nextCached && canvasRef.current) {
        blitStaticFront(canvasRef.current, nextCached);
        markPainted(nextFinishId);
        return;
      }
      loadAndRender(openRef.current ? 0 : 1);
    });
    themeObs.observe(document.documentElement, { attributes: true, attributeFilter: ["data-theme"] });
    return () => {
      active = false;
      cancelQueued?.();
      themeObs.disconnect();
    };
  }, [person, settled, pictures, logo, glbUrl, featherWatermarkUrl, releaseCount]);

  return (
    <span className={"card3d " + styles.face}>
      {!painted && (
        <span className={styles.proof}>
          <img className={styles.wordmark} src={logo} alt="" />
          {person.pic && <img className={styles.portrait} src={pictures + person.pic} alt="" />}
          <small>No. {no4(person.no)}</small><strong>{person.name}</strong><span>{person.role}</span>
        </span>
      )}
      <canvas ref={canvasRef} className={styles.faceCanvas} aria-hidden="true" />
    </span>
  );
}

// Each object keeps its printed aspect ratio. Its yaw and the overlap of
// its neighbours determine how much of its labelled outer edge is exposed.
function pose(distance, cardWidth, pitch, narrow, no, smallSlot) {
  if (!distance) return { zIndex: 100, "--y": `${-cardWidth * (narrow ? .33 : .15)}px` };
  // With only one or two neighbours, give each a readable view of its print.
  if (smallSlot !== null) {
    return {
      zIndex: 99, "--x": `${smallSlot * cardWidth * (narrow ? .38 : .86)}px`, "--y": `${cardWidth * (narrow ? .31 : .1)}px`,
      "--roll": `${smallSlot * 4}deg`, "--yaw": `${-smallSlot * 16}deg`, "--size": .63,
    };
  }
  const side = Math.sign(distance);
  const d = Math.abs(distance);
  const near = Math.exp(-d / 2.4);
  const yaw = narrow ? 74 - 7 * near : 63 - 20 * near;
  const scale = .75 + near * .17;
  const projected = cardWidth * scale * Math.cos(yaw * Math.PI / 180);
  const exposedEdge = cardWidth * (narrow ? .33 + .05 * (1 - near) : .46 + .24 * (1 - near)) + d * pitch;
  const x = exposedEdge - projected / 2;
  const y = cardWidth * (narrow ? .32 : .15 - .12 * near) + ((no * 7) % 13 - 6) * (1 - near);
  return {
    zIndex: 100 - d,
    "--x": `${side * x}px`, "--y": `${y}px`, "--roll": `${side * (3 + 4 * near)}deg`,
    "--yaw": `${-side * yaw}deg`, "--size": scale,
  };
}

export default function ContributorRack({ releaseCount, deck, index, select, drawing, remember }) {
  const history = useHistory();
  const profiles = useBaseUrl("/community/contributors/");
  const pictures = useBaseUrl("/img/contributors/");
  const logo = useBaseUrl("/img/logo_dark.svg");
  const glbUrl = useBaseUrl("/models/opendal-card.glb");
  const featherWatermarkUrl = useBaseUrl("/img/apache_feather_watermark.svg");
  const rack = useRef(null);
  const pointer = useRef(null);
  const sweep = useRef(null);
  const flow = useRef(null);
  const dragged = useRef(false);
  const [width, setWidth] = useState(900);
  const [settled, setSettled] = useState(true);
  const lastIndexRef = useRef(index);

  useEffect(() => {
    if (lastIndexRef.current === index) return undefined;
    lastIndexRef.current = index;
    setSettled(false);
    const timer = setTimeout(() => setSettled(true), 120);
    return () => clearTimeout(timer);
  }, [index]);
  const narrow = width < 620;
  const showAllFaces = deck.length <= 3;
  const sparse = deck.length <= 7;
  const pitch = sparse ? Math.min(width * .12, width * .45 / Math.max(1, deck.length)) : narrow ? 6 : 13;
  const cardWidth = Math.min(narrow ? 285 : 406, width * (narrow ? .70 : .39));
  const limit = Math.ceil(width / pitch / 2) + 4;
  const first = Math.max(0, index - limit);
  const visible = deck.slice(first, index + limit + 1);
  const current = deck[index];

  function stopFlow() {
    if (flow.current) cancelAnimationFrame(flow.current.frame);
    flow.current = null;
  }

  useIsomorphicLayoutEffect(() => {
    const element = rack.current;
    const resize = () => setWidth(element.clientWidth);
    resize();
    const observer = new ResizeObserver(resize);
    observer.observe(element);
    window.addEventListener("blur", stopFlow);
    return () => { window.removeEventListener("blur", stopFlow); observer.disconnect(); };
  }, []);

  useIsomorphicLayoutEffect(() => {
    sweep.current = null;
    pointer.current = null;
    return stopFlow;
  }, [deck, drawing]);

  // A held edge and a released drag both advance a fractional card position.
  // Edge speed follows pointer depth. A released drag loses speed over time.
  function startFlow(kind, speed) {
    const prior = flow.current;
    if (kind === "edge" && prior?.kind === kind && Math.sign(prior.speed) === Math.sign(speed)) {
      prior.speed = speed;
      return;
    }
    stopFlow();
    const motion = { kind, speed, position: index, frame: 0 };
    flow.current = motion;
    let last = performance.now() + (kind === "edge" ? 140 : 0);
    function advance(now) {
      if (now > last) {
        const dt = Math.min(now - last, 48) / 1000;
        last = now;
        motion.position += motion.speed * dt;
        select(clamp(Math.round(motion.position), 0, deck.length - 1));
        if (kind === "coast") motion.speed *= Math.exp(-dt / .17);
        if (Math.abs(motion.speed) < 2 || motion.position <= 0 || motion.position >= deck.length - 1) {
          stopFlow();
          return;
        }
      }
      motion.frame = requestAnimationFrame(advance);
    }
    motion.frame = requestAnimationFrame(advance);
  }

  useEffect(() => {
    const element = rack.current;
    let remainder = 0;
    function wheel(event) {
      if (event.ctrlKey || drawing || deck.length < 2) return;
      const delta = Math.abs(event.deltaX) > Math.abs(event.deltaY) ? event.deltaX : event.deltaY;
      if ((index === 0 && delta < 0) || (index === deck.length - 1 && delta > 0)) return;
      event.preventDefault();
      stopFlow();
      sweep.current = null;
      remainder += delta * (event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? width : 1);
      const steps = Math.trunc(remainder / pitch);
      if (steps) {
        remainder -= steps * pitch;
        select(clamp(index + steps, 0, deck.length - 1));
      }
    }
    element.addEventListener("wheel", wheel, { passive: false });
    return () => element.removeEventListener("wheel", wheel);
  }, [deck.length, index, drawing, width, pitch, select]);

  function keyDown(event) {
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey || drawing) return;
    if (event.key === "Enter" && event.target === rack.current) {
      rack.current.querySelector("a[data-open]")?.click();
      return;
    }
    const moves = { ArrowLeft: index - 1, ArrowRight: index + 1, PageUp: index - 12, PageDown: index + 12, Home: 0, End: deck.length - 1 };
    if (!Object.hasOwn(moves, event.key) || !deck.length) return;
    event.preventDefault();
    stopFlow();
    sweep.current = null;
    select(clamp(moves[event.key], 0, deck.length - 1));
    requestAnimationFrame(() => rack.current?.querySelector("a[data-open]")?.focus({ preventScroll: true }));
  }

  function move(event) {
    if (drawing || !current || !event.isPrimary) return;
    const gesture = pointer.current;
    if (gesture) {
      const dx = event.clientX - gesture.x;
      if (!dragged.current && (Math.abs(dx) < 6 || Math.abs(dx) < Math.abs(event.clientY - gesture.y))) return;
      dragged.current = true;
      event.currentTarget.setPointerCapture(event.pointerId);
      const dt = Math.max(1, event.timeStamp - gesture.time);
      gesture.speed = clamp((gesture.lastX - event.clientX) / pitch * 1000 / dt, -100, 100);
      gesture.lastX = event.clientX;
      gesture.time = event.timeStamp;
      select(clamp(gesture.index - Math.round(dx / pitch), 0, deck.length - 1));
      return;
    }
    if (event.pointerType !== "mouse") return;
    const card = event.target.closest("[data-card-index]");
    if (card?.hasAttribute("data-open")) {
      stopFlow();
      sweep.current = null;
      return;
    }
    if (showAllFaces) return;
    // A reader can head for the lifted card directly from a moving edge
    // or turn up from a horizontal sweep. Preserve that card on the way in.
    const last = sweep.current;
    const bounds = rack.current.getBoundingClientRect();
    const across = (event.clientX - bounds.left) / width;
    const edge = Math.max(0, 1 - Math.min(across, 1 - across) / .12);
    if (last) {
      const dx = event.clientX - last.x, dy = event.clientY - last.y;
      const open = rack.current.querySelector("[data-open]").getBoundingClientRect();
      const toX = open.left + open.width / 2 - last.x, toY = open.top + open.height / 2 - last.y;
      const sameSide = (toX - dx) * toX >= 0;
      const returningFromEdge = last.edge && sameSide && dx * toX > 0;
      const turningUp = dy < -Math.abs(dx) * .12;
      const paused = event.timeStamp - last.time > 120 && (last.y < open.bottom || dy < 0);
      const towardFace = dx * toX + dy * toY > .85 * Math.hypot(dx, dy) * Math.hypot(toX, toY);
      if (towardFace && (returningFromEdge || turningUp || last.approaching || paused) && (!edge || sameSide)) {
        stopFlow();
        sweep.current = { x: event.clientX, y: event.clientY, time: event.timeStamp, approaching: true };
        return;
      }
    }
    const rowHeight = (event.clientY - bounds.top) / bounds.height;
    if (edge > 0 && !sparse && (card || (rowHeight > .45 && rowHeight < .84))) {
      sweep.current = { x: event.clientX, y: event.clientY, time: event.timeStamp, edge: true };
      startFlow("edge", (across < .5 ? -1 : 1) * (6 + 26 * edge * edge));
      return;
    }
    stopFlow();
    if (!card && (!last || rowHeight < .45 || rowHeight > .84)) { sweep.current = null; return; }
    if (sweep.current?.fromX === undefined) {
      sweep.current = { fromX: event.clientX, index: card ? Number(card.dataset.cardIndex) : index };
    }
    Object.assign(sweep.current, { x: event.clientX, y: event.clientY, time: event.timeStamp });
    select(clamp(sweep.current.index + Math.round((event.clientX - sweep.current.fromX) / pitch), 0, deck.length - 1));
  }

  function release(event) {
    const gesture = pointer.current;
    pointer.current = null;
    if (dragged.current && gesture && event.timeStamp - gesture.time < 75 && Math.abs(gesture.speed) > 5 && !reducedMotion()) {
      startFlow("coast", gesture.speed);
    }
  }

  return (
    <>
      <div className={styles.rack} ref={rack} role="region" aria-label="Contributor deck" tabIndex={0}
        style={{ "--card-width": `${cardWidth}px`, "--aspect": W / H }} data-count={deck.length} data-drawing={drawing || undefined}
        onKeyDown={keyDown} onDragStart={(event) => event.preventDefault()}
        onPointerDown={(event) => {
          if (drawing || !event.isPrimary || event.button !== 0) return;
          stopFlow();
          pointer.current = { x: event.clientX, y: event.clientY, index, lastX: event.clientX, time: event.timeStamp, speed: 0 };
          sweep.current = null;
          dragged.current = false;
        }}
        onPointerMove={move} onPointerLeave={(event) => {
          sweep.current = null;
          if (flow.current?.kind === "edge") stopFlow();
          if (!event.currentTarget.hasPointerCapture(event.pointerId)) pointer.current = null;
        }}
        onPointerUp={release} onPointerCancel={() => { pointer.current = null; }}
        onLostPointerCapture={(event) => { if (event.target === event.currentTarget) pointer.current = null; }}
        onClickCapture={(event) => {
          if (event.detail && dragged.current) { event.preventDefault(); event.stopPropagation(); dragged.current = false; }
        }}>
        {visible.map((person, offset) => {
          const position = first + offset;
          const distance = position - index;
          const open = distance === 0;
          const printed = showAllFaces || Math.abs(distance) <= 1;
          let smallSlot = null;
          if (showAllFaces && !open) {
            if (deck.length === 2) smallSlot = narrow ? 0 : Math.sign(distance);
            else smallSlot = (position < index ? position : position - 1) === 0 ? -1 : 1;
          }
          return (
            <a key={person.id} className={styles.card} href={`${profiles}${encodeURIComponent(person.id)}/`}
              style={pose(distance, cardWidth, pitch, narrow, person.no, smallSlot)} data-card-index={position} data-id={person.id}
              data-printed={printed || undefined} data-open={open || undefined} data-right={distance > 0 || undefined} tabIndex={open ? 0 : -1}
              aria-label={`Open ${person.name}'s contributor card`} onClick={(event) => {
                if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                event.preventDefault();
                if (drawing) return;
                stopFlow();
                if (!open) { select(position); return; }
                remember();
                history.push(event.currentTarget.pathname);
              }}>
              {printed ? (
                <CardFace
                  person={person}
                  open={open}
                  settled={settled}
                  releaseCount={releaseCount}
                  logo={logo}
                  pictures={pictures}
                  glbUrl={glbUrl}
                  featherWatermarkUrl={featherWatermarkUrl}
                />
              ) : (
                <span className={styles.spine} aria-hidden="true">
                  {person.pic ? <img src={pictures + person.pic} alt="" draggable="false" /> : <b>{[...person.name][0]}</b>}
                  <strong>{person.name}</strong><small>{no4(person.no)}</small>
                </span>
              )}
            </a>
          );
        })}
        {!current && <p className={styles.empty} role="status">No matches. Try another name or area.</p>}
      </div>
      {current && (
        <div className={styles.cut}>
          <span role="status">{deck.length.toLocaleString("en")} {deck.length === 1 ? "card" : "cards"}</span>
          <input type="range" aria-label="Cut the deck" min={0} max={Math.max(1, deck.length - 1)} value={index}
            aria-valuetext={`${current.name}, ${index + 1} of ${deck.length}`} disabled={deck.length < 2 || drawing}
            onChange={(event) => { stopFlow(); sweep.current = null; select(Number(event.target.value)); }} />
        </div>
      )}
    </>
  );
}
