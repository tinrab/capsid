# Renders a picture of each .glb file with Cycles.
# blender -b --python render.py -- --out pictures FILE...
import argparse
import math
import os
import sys

import bpy

arguments = argparse.ArgumentParser()
arguments.add_argument("--out", required=True)
arguments.add_argument("--samples", type=int, default=32)
arguments.add_argument("files", nargs="+")
options = arguments.parse_args(sys.argv[sys.argv.index("--") + 1 :])
for file in options.files:
    bpy.ops.wm.read_factory_settings(use_empty=True)
    bpy.ops.import_scene.gltf(filepath=os.path.abspath(file))
    bpy.ops.object.light_add(type="SUN", rotation=(0.7, 0.2, 0.5))
    bpy.context.object.data.energy = 4
    bpy.ops.object.camera_add(location=(0, -7, 2.4), rotation=(math.radians(80), 0, 0))
    scene = bpy.context.scene
    scene.camera = bpy.context.object
    scene.world = bpy.data.worlds.new("sky")
    scene.world.color = (0.5, 0.7, 1.0)
    scene.render.engine = "CYCLES"
    scene.cycles.samples = options.samples
    scene.render.resolution_x = scene.render.resolution_y = 256
    stem = os.path.splitext(os.path.basename(file))[0]
    scene.render.filepath = os.path.abspath(os.path.join(options.out, f"{stem}.png"))
    bpy.ops.render.render(write_still=True)
