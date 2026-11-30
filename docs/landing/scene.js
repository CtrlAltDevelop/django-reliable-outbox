import * as THREE from "./vendor/three/three.module.min.js";

const canvas = document.getElementById("scene");
const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
if (!canvas || reduceMotion) {
  if (canvas) canvas.remove();
} else {
  runScene(canvas);
}

function runScene(canvas) {
  const scene = new THREE.Scene();
  scene.fog = new THREE.FogExp2(0x0b0e14, 0.045);

  const camera = new THREE.PerspectiveCamera(
    50,
    window.innerWidth / window.innerHeight,
    0.1,
    100
  );
  camera.position.set(0, 1.4, 11);

  const renderer = new THREE.WebGLRenderer({
    canvas,
    antialias: true,
    alpha: true,
  });
  renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
  renderer.setSize(window.innerWidth, window.innerHeight);

  scene.add(new THREE.AmbientLight(0x4a5570, 1.1));
  const key = new THREE.PointLight(0x5eead4, 40, 30);
  key.position.set(-6, 5, 6);
  scene.add(key);
  const rim = new THREE.PointLight(0x60a5fa, 30, 30);
  rim.position.set(7, -3, 4);
  scene.add(rim);

  // --- Pipeline nodes: App -> Outbox (DB) -> Worker -> Destinations ---
  const nodeDefs = [
    { x: -6.4, color: 0xf472b6, label: "app" }, // app / view
    { x: -2.1, color: 0x5eead4, label: "db" }, // outbox row in postgres
    { x: 2.1, color: 0x60a5fa, label: "worker" }, // outbox_worker
  ];
  const destY = [1.6, 0, -1.6];

  const nodeGroup = new THREE.Group();
  scene.add(nodeGroup);

  const nodeGeo = new THREE.IcosahedronGeometry(0.55, 0);
  const nodes = nodeDefs.map((def) => {
    const mat = new THREE.MeshStandardMaterial({
      color: def.color,
      roughness: 0.35,
      metalness: 0.2,
      emissive: def.color,
      emissiveIntensity: 0.15,
    });
    const mesh = new THREE.Mesh(nodeGeo, mat);
    mesh.position.set(def.x, 0, 0);
    nodeGroup.add(mesh);
    return mesh;
  });

  const destGeo = new THREE.OctahedronGeometry(0.38, 0);
  const destColors = [0xf472b6, 0x5eead4, 0x60a5fa];
  const destinations = destY.map((y, i) => {
    const mat = new THREE.MeshStandardMaterial({
      color: destColors[i],
      roughness: 0.4,
      metalness: 0.15,
      emissive: destColors[i],
      emissiveIntensity: 0.12,
    });
    const mesh = new THREE.Mesh(destGeo, mat);
    mesh.position.set(6.2, y, 0);
    nodeGroup.add(mesh);
    return mesh;
  });

  // Connective lines along the pipeline
  function connect(a, b, color) {
    const points = [a.clone(), b.clone()];
    const geo = new THREE.BufferGeometry().setFromPoints(points);
    const mat = new THREE.LineBasicMaterial({ color, transparent: true, opacity: 0.25 });
    return new THREE.Line(geo, mat);
  }
  nodeGroup.add(connect(nodes[0].position, nodes[1].position, 0x5eead4));
  nodeGroup.add(connect(nodes[1].position, nodes[2].position, 0x60a5fa));
  destinations.forEach((d) => nodeGroup.add(connect(nodes[2].position, d.position, 0x3a4256)));

  // --- Particles that travel app -> db -> worker -> a destination ---
  const PARTICLE_COUNT = 42;
  const particleGeo = new THREE.SphereGeometry(0.075, 10, 10);
  const particles = [];
  for (let i = 0; i < PARTICLE_COUNT; i++) {
    const destIndex = i % destinations.length;
    const mat = new THREE.MeshBasicMaterial({ color: destColors[destIndex] });
    const mesh = new THREE.Mesh(particleGeo, mat);
    const path = [
      nodes[0].position,
      nodes[1].position,
      nodes[2].position,
      destinations[destIndex].position,
    ];
    mesh.userData = {
      path,
      t: Math.random() * path.length,
      speed: 0.28 + Math.random() * 0.22,
    };
    scene.add(mesh);
    particles.push(mesh);
  }

  function placeOnPath(mesh) {
    const { path, t } = mesh.userData;
    const segCount = path.length - 1;
    const clamped = Math.min(t, segCount - 0.0001);
    const seg = Math.floor(clamped);
    const localT = clamped - seg;
    const a = path[seg];
    const b = path[seg + 1];
    mesh.position.lerpVectors(a, b, localT);
    const scale = 0.6 + 0.4 * Math.sin(localT * Math.PI);
    mesh.scale.setScalar(scale);
  }

  // Background starfield for depth
  const starGeo = new THREE.BufferGeometry();
  const starCount = 600;
  const starPos = new Float32Array(starCount * 3);
  for (let i = 0; i < starCount; i++) {
    starPos[i * 3] = (Math.random() - 0.5) * 60;
    starPos[i * 3 + 1] = (Math.random() - 0.5) * 40;
    starPos[i * 3 + 2] = (Math.random() - 0.5) * 60 - 10;
  }
  starGeo.setAttribute("position", new THREE.BufferAttribute(starPos, 3));
  const starMat = new THREE.PointsMaterial({ color: 0x2a3348, size: 0.045 });
  scene.add(new THREE.Points(starGeo, starMat));

  const clock = new THREE.Clock();
  let frame;

  function animate() {
    frame = requestAnimationFrame(animate);
    const dt = Math.min(clock.getDelta(), 0.05);
    const elapsed = clock.getElapsedTime();

    nodes.forEach((n, i) => {
      n.rotation.y += dt * 0.4;
      n.rotation.x += dt * 0.15;
      n.position.y = Math.sin(elapsed * 0.8 + i) * 0.12;
    });
    destinations.forEach((n, i) => {
      n.rotation.y -= dt * 0.5;
      n.rotation.x += dt * 0.2;
    });

    particles.forEach((p) => {
      p.userData.t += dt * p.userData.speed;
      if (p.userData.t >= p.userData.path.length - 1) {
        p.userData.t = 0;
      }
      placeOnPath(p);
    });

    nodeGroup.rotation.y = Math.sin(elapsed * 0.05) * 0.08;
    camera.position.x = Math.sin(elapsed * 0.04) * 0.8;
    camera.lookAt(0, 0, 0);

    renderer.render(scene, camera);
  }
  animate();

  function onResize() {
    camera.aspect = window.innerWidth / window.innerHeight;
    camera.updateProjectionMatrix();
    renderer.setSize(window.innerWidth, window.innerHeight);
  }
  window.addEventListener("resize", onResize);

  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      cancelAnimationFrame(frame);
    } else {
      clock.getDelta();
      animate();
    }
  });
}
