/* Landing page behaviour for dsc-databricks: the hero animation, the example
 * switch and the header background. Loaded only by overrides/home.html, and
 * free of dependencies. */

(function () {
  "use strict";

  /* ---------------------------------------------------------------------- */
  /* Header                                                                 */
  /* ---------------------------------------------------------------------- */

  function updateHeader() {
    document.body.classList.toggle("mdx-scrolled", window.scrollY > 24);
  }

  window.addEventListener("scroll", updateHeader, { passive: true });
  updateHeader();

  /* ---------------------------------------------------------------------- */
  /* Examples                                                               */
  /* ---------------------------------------------------------------------- */

  /* Without scripting all examples are visible below each other and the
     buttons stay hidden. */
  var group = document.querySelector(".mdx-switch");
  var buttons = Array.from(group.children);
  var examples = Array.from(document.querySelectorAll(".mdx-example"));

  function show(index) {
    buttons.forEach(function (button, i) {
      button.setAttribute("aria-pressed", String(i === index));
      examples[i].hidden = i !== index;
    });
  }

  buttons.forEach(function (button, i) {
    button.addEventListener("click", function () {
      show(i);
    });
  });
  group.hidden = false;
  show(0);

  if (navigator.clipboard && navigator.clipboard.writeText) {
    examples.forEach(function (example) {
      var copy = document.createElement("button");
      var reset;
      copy.type = "button";
      copy.textContent = "Copy";
      copy.setAttribute("aria-live", "polite");
      copy.addEventListener("click", async function () {
        clearTimeout(reset);
        try {
          await navigator.clipboard.writeText(example.querySelector("pre").textContent);
          copy.textContent = "Copied";
        } catch (error) {
          copy.textContent = "Copy failed";
        }
        reset = setTimeout(function () {
          copy.textContent = "Copy";
        }, 2500);
      });
      example.querySelector("figcaption").appendChild(copy);
    });
  }

  /* ---------------------------------------------------------------------- */
  /* Hero animation                                                         */
  /* ---------------------------------------------------------------------- */

  /* Every trail is one setting. It drifts in from the outside in warm colors,
     passes through the narrow throat in the middle, which stands for the DSC
     engine, and settles into orbit on one of three stacked discs in cool
     colors. A trail's position follows directly from its progress `s`, from 0
     to 1, so nothing is simulated or stored between frames. */

  var canvas = document.querySelector(".mdx-hero__canvas");
  var context = canvas.getContext("2d");
  if (!context) {
    return;
  }

  var BACKGROUND = "#020506";
  var DRIFT = [[255, 104, 72], [255, 176, 92]];
  var DESIRED = [[72, 222, 208], [96, 170, 255]];
  var HOT = [255, 250, 236];

  var THROAT = 0.52; // progress at which a trail passes the engine
  var THROAT_Y = 1.02;
  var RINGS = [0.5, 0.8, 1.06, 1.24, 1.34, 1.4];
  var DISCS = [0.1, -0.5, -1.1];
  var SEGMENTS = 42;
  var TURN = Math.PI * 2;

  var glow = document.createElement("canvas");
  var glowContext = glow.getContext("2d");
  var counts = document.querySelector(".mdx-hero__counts");
  var outputs = counts.querySelectorAll("output");
  var reduced = window.matchMedia("(prefers-reduced-motion: reduce)");

  var trails = [];
  var ratio = 1;
  var time = 40; // starts well filled, and is the still frame for reduced motion
  var previous = 0;
  var request = 0;
  var visible = true;
  var counted = -1;
  var pointer = { x: 0, y: 0 };
  var lean = { x: 0, y: 0 };
  var point = [0, 0, 0];

  function smooth(from, to, x) {
    x = Math.min(1, Math.max(0, (x - from) / (to - from)));
    return x * x * (3 - 2 * x);
  }

  function createTrails(amount) {
    /* A fixed seed, so every visitor gets the same composition. */
    var seed = 7;
    function random() {
      seed = (seed * 16807) % 2147483647;
      return seed / 2147483647;
    }

    return Array.from({ length: amount }, function (_, i) {
      return {
        offset: random(),
        speed: 0.032 + random() * 0.02,
        angle: random() * TURN,
        distance: 1.8 + random() * 3.8,
        lift: -0.5 + random() * 2.3,
        wild: 0.4 + random(),
        turns: 1.1 + random() * 1.3,
        phase1: random() * TURN,
        phase2: random() * TURN,
        ring: RINGS[i % 6],
        disc: DISCS[(i * 7 + (i % 5)) % 3],
        orbit: 11 + random() * 5,
        tone: random() < 0.35 ? 1 : 0
      };
    });
  }

  /* Writes the position of a trail at progress `s` to `point`. */
  function locate(trail, s) {
    var radius, y, angle, u;

    if (s < THROAT) {
      u = s / THROAT;
      var out = Math.pow(1 - u, 1.7);
      var wobble = out * trail.wild;
      angle = trail.angle + trail.turns * (1 - Math.pow(1 - u, 2.4)) * TURN;
      radius =
        0.05 +
        trail.distance * out +
        wobble * 0.55 * Math.sin(angle * 1.7 + trail.phase1);
      y =
        THROAT_Y +
        trail.lift * out +
        0.42 * Math.pow(1 - u, 0.6) * (1 - out) +
        wobble * 0.75 * Math.sin(angle * 1.3 + trail.phase2);
    } else {
      u = (s - THROAT) / (1 - THROAT);
      angle = trail.angle + trail.turns * TURN + u * trail.orbit;
      radius = 0.05 + (trail.ring - 0.05) * smooth(0.1, 0.42, u);
      y = THROAT_Y + (trail.disc - THROAT_Y) * smooth(0, 0.2, u);
    }

    point[0] = Math.cos(angle) * radius;
    point[1] = y;
    point[2] = Math.sin(angle) * radius;
  }

  function draw() {
    var width = canvas.width;
    var height = canvas.height;
    var wide = width / ratio > 900;

    context.globalCompositeOperation = "source-over";
    context.fillStyle = BACKGROUND;
    context.fillRect(0, 0, width, height);
    context.globalCompositeOperation = "lighter";

    /* Beside the text on wide screens, above it on narrow ones. */
    var centerX = width * (wide ? 0.69 : 0.56);
    var centerY = height * (wide ? 0.47 : 0.3);
    var scale =
      Math.min(width * (wide ? 0.34 : 0.62), height * 0.52) * 2.55 * 0.56;

    lean.x += (pointer.x - lean.x) * 0.04;
    lean.y += (pointer.y - lean.y) * 0.04;
    var yaw = time * 0.05 + lean.x * 0.35;
    var tilt = 0.42 + lean.y * 0.16;
    var roll = -0.16 + lean.x * 0.04;
    var cosYaw = Math.cos(yaw), sinYaw = Math.sin(yaw);
    var cosTilt = Math.cos(tilt), sinTilt = Math.sin(tilt);
    var cosRoll = Math.cos(roll), sinRoll = Math.sin(roll);

    var totals = [0, 0, 0];

    trails.forEach(function (trail) {
      var head = (trail.offset + time * trail.speed) % 1.18;
      var length = head < THROAT ? 0.21 : 0.21 + (head - THROAT) * 0.3;
      totals[head < 0.44 ? 0 : head < 0.68 ? 1 : 2]++;

      var drift = DRIFT[trail.tone];
      var desired = DESIRED[trail.tone];
      var drawing = false;
      var lastX, lastY, fromX, fromY;

      for (var i = 0; i <= SEGMENTS; i++) {
        var s = head - length * (1 - i / SEGMENTS);
        if (s < 0 || s > 1) {
          drawing = false;
          continue;
        }

        locate(trail, s);
        var x1 = point[0] * cosYaw - point[2] * sinYaw;
        var z1 = point[0] * sinYaw + point[2] * cosYaw;
        var y2 = point[1] * cosTilt - z1 * sinTilt;
        var depth = 3.4 + (point[1] * sinTilt + z1 * cosTilt) * 0.55;
        if (depth < 0.5) {
          drawing = false;
          continue;
        }
        var x = ((x1 * cosRoll - y2 * sinRoll) * scale) / depth + centerX;
        var y = (-(x1 * sinRoll + y2 * cosRoll) * scale) / depth + centerY;

        if (drawing) {
          var fade =
            Math.min(1, s / 0.1) *
            Math.min(1, (1 - s) / 0.1) *
            Math.pow(i / SEGMENTS, 1.1);
          var near = Math.max(0.25, Math.min(1, 1.5 - depth * 0.22));
          var heat = 0.55 * Math.exp(-Math.pow((s - 0.55) / 0.07, 2));
          var blend = Math.min(1, Math.max(0, (s - 0.5) / 0.14));
          var color = HOT.map(function (hot, j) {
            var base = drift[j] + (desired[j] - drift[j]) * blend;
            return Math.round(base * (1 - heat) + hot * heat);
          });
          var alpha = fade * near * (blend ? 0.62 : 0.72);

          /* Curves between the midpoints, so that bends stay round. */
          var middleX = (lastX + x) / 2;
          var middleY = (lastY + y) / 2;
          context.strokeStyle =
            "rgba(" + color.join(",") + "," + alpha.toFixed(3) + ")";
          context.lineWidth = ratio * (0.7 + 0.8 * near);
          context.beginPath();
          context.moveTo(fromX, fromY);
          context.quadraticCurveTo(lastX, lastY, middleX, middleY);
          context.stroke();
          fromX = middleX;
          fromY = middleY;
        } else {
          fromX = x;
          fromY = y;
        }
        lastX = x;
        lastY = y;
        drawing = true;
      }
    });

    addGlow();
    updateCounts(totals);
  }

  /* Adds blurred light by drawing the picture over itself at a half, a
     quarter and an eighth of its size. */
  function addGlow() {
    var source = canvas;
    var width = canvas.width;
    var height = canvas.height;

    glowContext.globalCompositeOperation = "copy";
    context.imageSmoothingQuality = "high";
    [0.36, 0.675, 0.675].forEach(function (strength) {
      var w = width >> 1;
      var h = height >> 1;
      glowContext.drawImage(source, 0, 0, width, height, 0, 0, w, h);
      context.globalAlpha = strength;
      context.drawImage(glow, 0, 0, w, h, 0, 0, canvas.width, canvas.height);
      source = glow;
      width = w;
      height = h;
    });
    context.globalAlpha = 1;
  }

  /* Four times a second is enough to read, and cheaper than every frame. */
  function updateCounts(totals) {
    var now = Math.floor(time * 4);
    if (now === counted) {
      return;
    }
    counted = now;
    totals.forEach(function (total, i) {
      outputs[i].textContent = String(total).padStart(3, "0");
    });
  }

  function resize() {
    if (!canvas.clientWidth) {
      return;
    }
    ratio = Math.min(window.devicePixelRatio || 1, 1.75);
    canvas.width = canvas.clientWidth * ratio;
    canvas.height = canvas.clientHeight * ratio;
    glow.width = Math.max(1, canvas.width >> 1);
    glow.height = Math.max(1, canvas.height >> 1);
    trails = createTrails(canvas.clientWidth < 700 ? 86 : 144);
    counted = -1;
    draw();
  }

  function frame(now) {
    request = requestAnimationFrame(frame);
    time += Math.min(0.05, (now - (previous || now)) / 1000);
    previous = now;
    draw();
  }

  /* Runs only while the hero can be seen and the reader accepts motion. */
  function update() {
    cancelAnimationFrame(request);
    previous = 0;
    if (visible && !document.hidden && !reduced.matches) {
      request = requestAnimationFrame(frame);
    }
  }

  window.addEventListener(
    "pointermove",
    function (event) {
      pointer.x = event.clientX / window.innerWidth - 0.5;
      pointer.y = event.clientY / window.innerHeight - 0.5;
    },
    { passive: true }
  );
  document.addEventListener("visibilitychange", update);
  reduced.addEventListener("change", update);
  new ResizeObserver(resize).observe(canvas);
  new IntersectionObserver(function (entries) {
    visible = entries[entries.length - 1].isIntersecting;
    update();
  }).observe(canvas);

  counts.hidden = false;
})();
