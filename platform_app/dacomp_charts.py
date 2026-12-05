"""Render optional DAComp analysis charts from bounded read-only query results."""

import json
import math
import re

from platform_app.bird_prediction import read_sqlite

CHART = re.compile(r"^```chart\s*\n(.*?)\n```[ \t]*$", re.DOTALL | re.MULTILINE)


def render_chart(database, specification, destination):
    from matplotlib import rc_context
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure
    from matplotlib.font_manager import fontManager

    if not isinstance(specification, dict) or set(specification) != {"type", "title", "sql"}:
        raise ValueError("Chart specification requires type, title and SQL")
    kind, title, query = (specification[name] for name in ("type", "title", "sql"))
    if kind not in ("bar", "line", "scatter") or not isinstance(title, str) or not 1 <= len(title) <= 100:
        raise ValueError("Invalid chart type or title")
    if not isinstance(query, str) or not 1 <= len(query) <= 5000:
        raise ValueError("Chart SQL is missing or exceeds its size budget")
    columns, rows = read_sqlite(database, query, enforce_contract=True, limit=80)
    if [column.casefold() for column in columns] != ["x", "y"] or not rows:
        raise ValueError("Chart query must return nonempty columns x and y")
    if any(not isinstance(y, (int, float)) or not math.isfinite(y) for _, y in rows):
        raise ValueError("Chart y values must be finite numbers")
    numeric_x = all(isinstance(x, (int, float)) and math.isfinite(x) for x, _ in rows)
    if kind == "scatter" and not numeric_x:
        raise ValueError("Scatter chart requires finite numeric x values")
    if any(x is None or not isinstance(x, (int, float, str)) for x, _ in rows):
        raise ValueError("Chart x values must be non-null numeric or text scalars")

    fonts = {item.name for item in fontManager.ttflist}
    family = next((font for font in ("Microsoft YaHei", "Noto Sans CJK SC", "SimHei") if font in fonts), "DejaVu Sans")
    with rc_context({"text.parse_math": False, "font.family": family}):
        figure = Figure(figsize=(8, 4.2), layout="constrained")
        panel = figure.subplots()
        y_values = [y for _, y in rows]
        x_values = [x for x, _ in rows] if numeric_x and kind != "bar" else list(range(len(rows)))
        if kind == "bar":
            panel.bar(x_values, y_values, color="#206275")
        elif kind == "line":
            panel.plot(x_values, y_values, color="#206275", marker="." if len(rows) < 40 else None)
        else:
            panel.scatter(x_values, y_values, s=22, alpha=0.7, color="#206275")
        if not numeric_x or kind == "bar":
            step = max(1, math.ceil(len(rows) / 12))
            panel.set_xticks(x_values[::step], [str(x)[:40] for x, _ in rows[::step]], rotation=35, ha="right")
        panel.set_title(title)
        panel.grid(axis="y", alpha=0.2)
        panel.set_axisbelow(True)
        FigureCanvasAgg(figure).print_png(destination)
    return title


def add_charts(answer, database, directory):
    blocks = list(CHART.finditer(answer))
    if len(blocks) > 3:
        raise ValueError("Use at most three charts in a DAComp analysis")
    images = {}
    for index, block in enumerate(blocks, 1):
        name = f"chart-{index}.png"
        title = render_chart(database, json.loads(block[1]), directory / name)
        images[name] = directory / name
        caption = title.replace("[", "(").replace("]", ")").replace("\n", " ")
        answer = answer.replace(block[0], f"![{caption}]({name})", 1)
    return answer, images
