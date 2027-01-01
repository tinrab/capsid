"""Runs in Blender for `capsid blender start`: it takes code over a socket, one
piece at a time, and keeps the scene and the variables between them."""

import contextlib
import io
import json
import linecache
import os
import signal
import socket
import sys
import traceback
from functools import partial
from pathlib import Path

import bpy
from mathutils import Vector

STATE = Path("/var/lib/capsid-blender")

SOCKET = STATE / "socket"

# The scene as the last code left it, for the Blender after a crash.
COPY = STATE / "scene.blend"

# What the copy is called while a Blender opens it, so that one which can't be
# opened is tried only once.
OPENING = STATE / "opening.blend"

PICTURES = STATE / "pictures"

# An answer has to fit into what the sandbox keeps of a command's output.
MAX_RESULT_BYTES = 32 * 1024

MAX_OUTPUT_BYTES = 8 * 1024

MAX_ERROR_BYTES = 4 * 1024

MAX_NAMES = 50

KEPT_PICTURES = 32

PICTURE_SIDE = 768

DIRECTIONS = {
    "iso": (1, -1.4, 0.9),
    "front": (0, -1, 0),
    "back": (0, 1, 0),
    "left": (-1, 0, 0),
    "right": (1, 0, 0),
    "top": (0, -0.001, 1),
    "bottom": (0, -0.001, -1),
}


class Stopped(BaseException):
    """Ends the code, past any `except Exception` in it."""


running = False


def interrupt(number, _frame):
    if running:
        took = number == signal.SIGALRM
        raise Stopped("the code took too long" if took else "the code was cancelled")


def tail(text, limit):
    data = text.encode(errors="replace")
    cut = "[…]" if len(data) > limit else ""
    return cut + data[-limit:].decode(errors="ignore")


def plain(value):
    """What JSON has no type for: a vector or a set as a list, and the rest as
    Python prints it."""
    try:
        return list(value) if hasattr(value, "__len__") else repr(value)
    except TypeError:
        return repr(value)


def encoded(result):
    try:
        text = json.dumps(result, default=plain, allow_nan=False)
    except (TypeError, ValueError):
        # A key that is no text, a number that is none, or a cycle.
        text = json.dumps(repr(result))
    if len(text) > MAX_RESULT_BYTES:
        raise ValueError(
            f"it has {len(text)} bytes, and {MAX_RESULT_BYTES} fit; "
            "return less, or write it to a file under /work"
        )
    return json.loads(text)


def run(code, timeout, scope):
    """Runs the code, and returns why it failed, if it did."""
    global running
    lines = code.splitlines(keepends=True)
    linecache.cache["<code>"] = (len(code), None, lines, "<code>")
    scope.pop("result", None)
    try:
        compiled = compile(code, "<code>", "exec")
        running = True
        # Again each second, for code that catches everything.
        signal.setitimer(signal.ITIMER_REAL, timeout, 1)
        exec(compiled, scope)
    except SystemExit:
        pass
    except Stopped as stopped:
        return f"{stopped}; what it did until then is in the scene"
    except BaseException as error:
        # Without the frame of this function.
        error.__traceback__ = error.__traceback__ and error.__traceback__.tb_next
        return "".join(traceback.format_exception(error))
    finally:
        running = False
        signal.setitimer(signal.ITIMER_REAL, 0)
    return None


def corners(instance):
    return [instance.matrix_world @ Vector(at) for at in instance.object.bound_box]


def visible_box():
    """The middle and the radius of all that is visible."""
    depsgraph = bpy.context.evaluated_depsgraph_get()
    kinds = {
        "MESH",
        "CURVE",
        "CURVES",
        "FONT",
        "SURFACE",
        "META",
        "POINTCLOUD",
        "VOLUME",
    }
    low, high = Vector((float("inf"),) * 3), Vector((float("-inf"),) * 3)
    for instance in depsgraph.object_instances:
        if instance.object.type not in kinds or instance.object.hide_render:
            continue
        for corner in corners(instance):
            low = Vector(map(min, low, corner))
            high = Vector(map(max, high, corner))
    if low.x > high.x:
        return Vector(), 1.0
    return (low + high) / 2, max((high - low).length / 2, 0.001)


def copy_visibility(source, target):
    """Hides in one view layer what another one hides."""
    target.exclude = source.exclude
    target.hide_viewport = source.hide_viewport
    for child in source.children:
        if child.name in target.children:
            copy_visibility(child, target.children[child.name])


@contextlib.contextmanager
def as_in_viewport():
    """What the eye in the outliner hides, a render shows, and Workbench draws a
    material in its colour for the viewport, which code that sets up a shader
    leaves grey."""
    hidden = [
        item
        for item in bpy.context.view_layer.objects
        if item.hide_get() and not item.hide_render
    ]
    colors = []
    for material in bpy.data.materials:
        tree = material.node_tree
        for node in tree.nodes if tree else ():
            color = (
                node.inputs.get("Base Color")
                if node.type == "BSDF_PRINCIPLED"
                else None
            )
            if color and not color.is_linked and material.library is None:
                colors.append((material, tuple(material.diffuse_color)))
                material.diffuse_color = color.default_value
                break
    for item in hidden:
        item.hide_render = True
    try:
        yield
    finally:
        for item in hidden:
            item.hide_render = False
        for material, color in colors:
            material.diffuse_color = color


def look(view, path):
    """Renders a view of the visible objects with Workbench, through a scene
    and a camera that are gone afterwards."""
    source = bpy.context.scene
    layer = bpy.context.view_layer.layer_collection
    scene = bpy.data.scenes.new("capsid-look")
    camera = bpy.data.cameras.new("capsid-look")
    eye = bpy.data.objects.new("capsid-look", camera)
    world = bpy.data.worlds.new("capsid-look")
    try:
        for collection in source.collection.children:
            scene.collection.children.link(collection)
        for item in source.collection.objects:
            scene.collection.objects.link(item)
        scene.frame_set(source.frame_current)
        copy_visibility(layer, scene.view_layers[0].layer_collection)
        if view == "camera":
            if source.camera is None:
                raise ValueError("the scene has no camera")
            scene.camera = source.camera
            width, height = source.render.resolution_x, source.render.resolution_y
        else:
            scene.collection.objects.link(eye)
            scene.camera = eye
            middle, radius = visible_box()
            direction = Vector(DIRECTIONS[view]).normalized()
            camera.type = "ORTHO"
            camera.ortho_scale = radius * 2.05
            camera.clip_start = radius * 0.01
            camera.clip_end = radius * 10
            eye.location = middle + direction * radius * 4
            eye.rotation_euler = (-direction).to_track_quat("-Z", "Y").to_euler()
            width = height = 1
        render = scene.render
        render.engine = "BLENDER_WORKBENCH"
        larger = max(width, height)
        render.resolution_x = max(PICTURE_SIDE * width // larger, 1)
        render.resolution_y = max(PICTURE_SIDE * height // larger, 1)
        render.filepath = str(path)
        render.image_settings.file_format = "PNG"
        shading = scene.display.shading
        shading.light = "STUDIO"
        shading.color_type = "MATERIAL"
        shading.show_cavity = True
        shading.show_object_outline = True
        scene.view_settings.view_transform = "Standard"
        world.color = (0.8, 0.8, 0.8)
        scene.world = world
        with as_in_viewport():
            bpy.ops.render.render(write_still=True, scene=scene.name)
    finally:
        bpy.data.scenes.remove(scene)
        bpy.data.objects.remove(eye)
        bpy.data.cameras.remove(camera)
        bpy.data.worlds.remove(world)


def summary():
    objects = list(bpy.context.scene.objects)
    depsgraph = bpy.context.evaluated_depsgraph_get()
    triangles = 0
    for instance in depsgraph.object_instances:
        if instance.object.type == "MESH":
            original = instance.object.original
            mesh = instance.object.data
            # What is being edited is evaluated without its faces.
            if original.mode == "EDIT":
                original.update_from_editmode()
                mesh = original.data
            triangles += len(mesh.loops) - 2 * len(mesh.polygons)
    return {
        "objects": len(objects),
        "names": [item.name for item in objects[:MAX_NAMES]],
        "triangles": triangles,
    }


def keep_copy():
    new = COPY.with_suffix(".new")
    bpy.ops.wm.save_as_mainfile(filepath=str(new), copy=True, check_existing=False)
    new.replace(COPY)


def forget_old_pictures():
    pictures = sorted(PICTURES.iterdir(), key=lambda path: path.stat().st_mtime)
    for path in pictures[:-KEPT_PICTURES]:
        path.unlink()


def answer(request, scope, ended):
    output, notes = io.StringIO(), []
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        error = run(request["code"], request["timeout"], scope)
    ended()
    result = None
    try:
        result = encoded(scope.get("result"))
    except Exception as failure:
        error = error or f"the result can't be returned: {failure}"

    def attempt(what, work):
        try:
            return work()
        except Exception as failure:
            notes.append(f"{what}: {failure}")
            return None

    pictures = []
    for view in request["look"]:
        path = PICTURES / f"{request['id']}-{view}.png"
        attempt(f"no picture of {view}", lambda: look(view, path))
        if path.exists():
            pictures.append({"view": view, "path": str(path)})
    attempt("old pictures stay", forget_old_pictures)
    scene = attempt("no summary of the scene", summary)
    attempt("the scene would be lost in a crash, since it can't be copied", keep_copy)
    return {
        "result": result,
        "output": tail(output.getvalue(), MAX_OUTPUT_BYTES),
        "error": error and tail(error, MAX_ERROR_BYTES),
        "scene": scene,
        "pictures": pictures,
        "notes": notes,
    }


def restore():
    """Opens what an earlier Blender left, and says whether there was one."""
    if OPENING.exists():
        OPENING.unlink()
        return True
    if not COPY.exists():
        return False
    COPY.replace(OPENING)
    bpy.ops.wm.open_mainfile(filepath=str(OPENING))
    OPENING.replace(COPY)
    return True


def send_to(connection, text):
    # Nobody waits any more if the client was killed.
    with contextlib.suppress(OSError):
        connection.sendall(text.encode(errors="replace"))


def main():
    signal.signal(signal.SIGALRM, interrupt)
    signal.signal(signal.SIGUSR1, interrupt)
    PICTURES.mkdir(exist_ok=True)
    restarted = restore()
    keep_copy()
    python = STATE / "python"
    python.unlink(missing_ok=True)
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    python.symlink_to(Path(sys.prefix) / "bin" / version)
    (STATE / "version").write_text(bpy.app.version_string)
    (STATE / "pid").write_text(str(os.getpid()))
    scope = {"__name__": "__main__", "bpy": bpy}
    with socket.socket(socket.AF_UNIX) as listener:
        # The sandbox is ready once this is there.
        listener.bind(str(SOCKET))
        listener.listen()
        while True:
            connection, _ = listener.accept()
            with connection, connection.makefile("rb") as reader:
                send = partial(send_to, connection)
                # The client watches the time of the code, and a line says that
                # it is over.
                reply = answer(json.loads(reader.read()), scope, lambda: send("\n"))
                reply["restarted"] = restarted
                restarted = False
                send(json.dumps(reply, ensure_ascii=False))


main()
