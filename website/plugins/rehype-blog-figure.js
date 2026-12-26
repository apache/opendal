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

// Wraps standalone paragraph images in blog posts in a framed <figure> with a
// numbered caption (from the image title or alt text).

function isImgNode(node) {
  if (!node) return false;
  if (node.type === "element" && node.tagName === "img") return true;
  if (
    (node.type === "mdxJsxFlowElement" || node.type === "mdxJsxTextElement") &&
    node.name === "img"
  ) {
    return true;
  }
  return false;
}

function getAttr(node, name) {
  if (node.type === "element") {
    const val = node.properties?.[name];
    return typeof val === "string" ? val.trim() : "";
  }
  const attr = (node.attributes || []).find(
    (item) => item.type === "mdxJsxAttribute" && item.name === name,
  );
  return typeof attr?.value === "string" ? attr.value.trim() : "";
}

function meaningfulChildren(node) {
  return (node.children || []).filter(
    (child) => !(child.type === "text" && !child.value.trim()),
  );
}

module.exports = function rehypeBlogFigure() {
  return (tree) => {
    let figureNumber = 0;

    function visit(parent) {
      if (!parent || !Array.isArray(parent.children)) return;

      for (let i = 0; i < parent.children.length; i += 1) {
        const node = parent.children[i];
        if (node.type === "element" && node.tagName === "p") {
          const children = meaningfulChildren(node);
          if (children.length === 1 && isImgNode(children[0])) {
            const img = children[0];
            const caption = getAttr(img, "title") || getAttr(img, "alt");
            figureNumber += 1;

            const figureChildren = [
              {
                type: "element",
                tagName: "div",
                properties: { className: ["odl-blog-fig-frame"] },
                children: [img],
              },
            ];

            if (caption) {
              figureChildren.push({
                type: "element",
                tagName: "figcaption",
                properties: { className: ["odl-blog-fig-cap"] },
                children: [
                  {
                    type: "element",
                    tagName: "span",
                    properties: { className: ["odl-blog-fig-num"] },
                    children: [{ type: "text", value: `Fig. ${figureNumber}` }],
                  },
                  {
                    type: "element",
                    tagName: "span",
                    properties: {},
                    children: [{ type: "text", value: caption }],
                  },
                ],
              });
            }

            parent.children[i] = {
              type: "element",
              tagName: "figure",
              properties: { className: ["odl-blog-fig"] },
              children: figureChildren,
            };
            continue;
          }
        }
        visit(node);
      }
    }

    visit(tree);
  };
};
