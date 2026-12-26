# Builds a low-poly tree for each name and exports it as a .glb file.
# blender -b --python build.py -- --out models NAME...
import argparse
import os
import random
import sys

import bpy


def material(name, color):
    made = bpy.data.materials.new(name)
    made.use_nodes = True
    made.node_tree.nodes["Principled BSDF"].inputs["Base Color"].default_value = color
    return made


def build(name):
    # The name is the seed, so it gives the same tree everywhere.
    pick = random.Random(name)
    bpy.ops.wm.read_factory_settings(use_empty=True)
    height = pick.uniform(0.6, 1.4)
    bpy.ops.mesh.primitive_cylinder_add(
        vertices=7, radius=0.12, depth=height, location=(0, 0, height / 2)
    )
    bpy.context.object.data.materials.append(material("bark", (0.2, 0.1, 0.05, 1)))
    leaves = material("leaves", (pick.uniform(0.02, 0.4), 0.35, 0.05, 1))
    layers = pick.randint(2, 4)
    for layer in range(layers):
        bpy.ops.mesh.primitive_cone_add(
            vertices=8,
            radius1=0.8 - 0.15 * layer,
            depth=0.9,
            location=(0, 0, height + 0.45 * layer),
            rotation=(0, 0, pick.uniform(0, 1)),
        )
        bpy.context.object.data.materials.append(leaves)


arguments = argparse.ArgumentParser()
arguments.add_argument("--out", required=True)
arguments.add_argument("names", nargs="+")
options = arguments.parse_args(sys.argv[sys.argv.index("--") + 1 :])
os.makedirs(options.out, exist_ok=True)
for name in options.names:
    if not name.startswith("tree_"):
        raise SystemExit(f"{name} is no tree")
    build(name)
    bpy.ops.export_scene.gltf(filepath=os.path.join(options.out, f"{name}.glb"))
