"""Built-in artwork and native CardKit compositions."""
from dataclasses import dataclass
from html import unescape
from unicodedata import east_asian_width, combining


@dataclass(frozen=True)
class Theme:
    label: str
    background: str
    foreground: str
    accent: str
    mark: str


THEMES = {
    "starflow": Theme("星流", "0,0,0", "66,95,115", "22,143,128", "✦"),
    "horizon": Theme("地平晨光", "18,45,45", "242,245,231", "243,200,140", "✦"),
    "lunar": Theme("月相手札", "246,241,229", "68,62,52", "135,110,57", "☾"),
    "orrery": Theme("黄铜星仪", "34,43,49", "245,232,206", "227,189,123", "✧"),
    "aurora": Theme("极光帷幕", "27,34,67", "242,239,251", "193,181,241", "✧"),
    "atlas": Theme("天青星图", "218,232,231", "36,77,83", "139,105,51", "✶"),
    "eclipse": Theme("双星凌日", "48,33,55", "249,228,220", "242,187,147", "◐"),
}
# Scene choices share the persisted starflow style and the same native controls.
# An empty palette inherits the client's light or dark surface.
SCENES = {
    "veil": Theme("洄光", "12,15,31", "238,237,248", "171,186,227", ""),
    "dust": Theme("浮念", "", "", "", ""),
    "river": Theme("月下行舟", "14,38,57", "250,248,229", "157,203,204", ""),
}
STYLE_LABELS = {"galaxy": "原版星系", **{k: v.label for k, v in SCENES.items()},
                **{k: v.label for k, v in THEMES.items() if k != "starflow"}}
STYLE_ALIASES = {"星流": "veil", "心流": "veil", "starflow": "veil", "回光": "veil", "复念": "dust"}


def header_choice(header):
    style = header.get("style", "galaxy")
    if style == "starflow" and header.get("edition") in SCENES:
        return header["edition"]
    return style


def colors(theme):
    return {f"cus-{index}": dict.fromkeys(("light_mode", "dark_mode"), f"rgba({rgb},1)")
            for index, rgb in enumerate((theme.background, theme.foreground, theme.accent))}


def column(elements, weight=0):
    return {"tag": "column", **({"width": "weighted", "weight": weight} if weight else {"width": "auto"}),
            "vertical_align": "center", "elements": elements}


def compact_identity_header(
    title,
    *,
    identity_label="",
    role_badge="",
    role_color="blue",
    status_text="",
    status_color="grey",
):
    """Minimal 1-line identity bar used once thinking/streaming ends (no persistent banner image)."""
    brand = identity_label or "Starflow"
    content = f"<font color='grey'>✦</font>  **{brand}**"
    if role_badge:
        content += f"  <text_tag color='{role_color}'>{role_badge}</text_tag>"
    if title and title != brand and title not in {"星流", "心流", "Starflow"}:
        content += f"  <font color='grey'>· {title}</font>"
    columns = [column([{"tag": "markdown", "text_size": "notation", "content": content}], 1)]
    if status_text:
        columns.append(column([{"tag": "markdown", "text_size": "notation",
                                "content": f"<font color='{status_color}'>{status_text}</font>"}], 0))
    return {"tag": "column_set", "element_id": "status", "flex_mode": "none",
            "horizontal_spacing": "8px", "padding": "0px", "columns": columns}


def studio_scene_header(
    title,
    art_key,
    scene,
    *,
    identity_label="",
    role_badge="",
    role_color="blue",
    sub_text="",
    badge_text="",
    badge_color="green",
    locale="",
):
    """Direction D: Dual-state studio header using existing scene art.

    Live states show the animated GIF ribbon with the active stage label;
    completed states settle onto the calm still PNG with an integrated Done
    badge and elapsed duration, keeping height tight and profile identity clear.
    """
    native = not scene.background
    default_brand = "Starflow" if locale == "en" else "星流"
    brand = identity_label or default_brand
    sub_color = "grey" if native else "cus-2"
    mark = f"**{brand}**" if native else f"<font color='cus-1'>**{brand}**</font>"
    if role_badge:
        mark += f"  <text_tag color='{role_color}'>{role_badge}</text_tag>"
    meta_parts = []
    if title and title != brand and title not in {"星流", "心流", "Starflow"}:
        meta_parts.append(title)
    if sub_text:
        meta_parts.append(sub_text)
    if meta_parts:
        mark += f"  <font color='{sub_color}'>{' · '.join(meta_parts)}</font>"
    label = {"tag": "markdown", "text_size": "normal_v2", "content": mark}
    columns = [column([label], 0 if art_key else 1)]
    if art_key:
        picture = {
            "tag": "img",
            "img_key": art_key,
            "alt": {"tag": "plain_text", "content": scene.label},
            "scale_type": "fit_horizontal",
            "preview": False,
        }
        if native:
            picture["transparent"] = True
        columns.append(column([picture], 1))
    if badge_text:
        tag_el = {
            "tag": "markdown",
            "text_size": "notation",
            "content": f"<text_tag color='{badge_color}'>{badge_text}</text_tag>",
        }
        columns.append(column([tag_el], 0))
    row = {"tag": "column_set", "element_id": "status", "flex_mode": "none", "columns": columns}
    if native:
        return {**row, "horizontal_spacing": "8px", "padding": "2px 0px 2px 0px"}
    return {
        **row,
        "background_style": "cus-0",
        "horizontal_spacing": "8px",
        "padding": "4px 10px 4px 12px",
    }


def scene_header(title, art_key, scene, *, identity_label="", role_badge="", role_color="blue", locale=""):
    """Native label, variable width art. Never bake the topic or any text into the GIF."""
    native = not scene.background
    default_brand = "Starflow" if locale == "en" else "星流"
    brand = identity_label or default_brand
    mark = f"**{brand}**" if native else f"<font color='cus-1'>\u2002**{brand}**</font>"
    if role_badge:
        mark += f"  <text_tag color='{role_color}'>{role_badge}</text_tag>"
    if title and title != brand and title not in {"星流", "心流", "Starflow"}:
        mark += f"  <font color='{'grey' if native else 'cus-2'}'>{title}</font>"
    label = {"tag": "markdown", "text_size": "normal_v2", "content": mark}
    columns = [column([label], 0 if art_key else 1)]
    if art_key:
        picture = {"tag": "img", "img_key": art_key, "alt": {"tag": "plain_text", "content": scene.label},
                   "scale_type": "fit_horizontal", "preview": False}
        if native:
            picture["transparent"] = True
        columns.append(column([picture], 1))
    row = {"tag": "column_set", "element_id": "status", "flex_mode": "none", "columns": columns}
    if native:
        return {**row, "horizontal_spacing": "8px", "padding": "0px"}
    return {**row, "background_style": "cus-0", "horizontal_spacing": "0px",
            "padding": "0px 0px 0px 12px" if art_key else "6px 12px 6px 12px"}


def starflow_art(header, *, terminal, waiting, animate, tool_running, has_body):
    """Resolve a single image key, including older preferences without stage art."""
    still = header.get("png", "")
    if terminal:
        return (header.get("error") or still) if terminal == "error" else still
    if waiting:
        return header.get("pause") or still
    if not animate:
        return still
    stage = "tool" if tool_running else "write" if has_body else "gif"
    return header.get(stage) or header.get("gif") or still


def themed_header(style, title, art_key, badge, *, layout=4, session_tag="", identity_label=""):
    # Title is escaped by the renderer before reaching CardKit Markdown.
    theme = THEMES[style]
    heading = f"{identity_label} · {title}" if identity_label and title and title != identity_label else (identity_label or title)
    label = {"tag": "markdown", "text_size": "notation",
             "content": f"<font color='cus-2'>{theme.mark}</font>" +
                        (f"  <font color='cus-1'>**{heading}**</font>" if heading else "")}
    caption = "星流" if style == "starflow" and layout < 4 else theme.label
    picture = {"tag": "img", "img_key": art_key, "alt": {"tag": "plain_text", "content": caption},
               "scale_type": "fit_horizontal", "transparent": True, "preview": False}
    # v1 is retained so replaying an existing receipt can reproduce its original card.
    modern = layout >= 2
    units = sum(2 if east_asian_width(c) in ("W", "F") else 1
                for c in unescape(title) if not combining(c))
    separate_title = modern and bool(art_key) and style != "horizon" and units > 10
    inline_title = bool(title) and not separate_title
    if style == "starflow":
        # Inherit the native light/dark card surface. The image is transparent.
        label["content"] = f"**{title}**" if title else caption
        if session_tag:
            label["content"] += f"  <font color='grey'>#{session_tag}</font>"
    if not art_key:
        columns = [column([label], 1), column([badge])]
    elif style == "starflow":
        columns = ([] if separate_title else [column([label])]) + [column([picture], 1), column([badge])]
    elif style == "horizon":
        caption = {**label, "content": label["content"] + "   " + badge["content"]}
        columns = [column([caption, picture], 1)]
    elif modern and style == "orrery":
        # IM preserves weighted mode but may normalize the reported numeric weights.
        crest = column([picture], 1) if layout >= 3 else {**column([picture]), "width": "64px"}
        text_weight = 4 if layout >= 3 else 1
        columns = [crest, column([label], text_weight), column([badge])] if inline_title else [crest, column([badge], text_weight)]
    elif style == "orrery":
        columns = [column([picture], 1), column([label], 3), column([badge])]
    elif style == "aurora":
        columns = [column(([label] if inline_title else []) + [badge], 2 if inline_title or not modern else 0), column([picture], 5)]
    elif style == "atlas":
        labels = ([label] if inline_title else []) + [badge]
        columns = [column([picture], 5), column([{**e, "text_align": "right"} for e in labels], 2 if inline_title or not modern else 0)]
    elif separate_title:
        columns = [column([picture], 1), column([badge])]
    else:
        columns = [column([label], 2 if inline_title or not modern else 0),
                   column([picture], 4 if style == "eclipse" else 5 if modern else 6), column([badge])]
    if separate_title:
        band = {"tag": "column_set", "flex_mode": "none", "horizontal_spacing": "8px", "columns": columns}
        columns = [{**column([label, band], 1), "vertical_spacing": "2px"}]
    if style == "starflow":
        return {"tag": "column_set", "element_id": "status", "flex_mode": "none",
                "columns": columns, "horizontal_spacing": "8px", "padding": "0px"}
    return {"tag": "column_set", "element_id": "status", "flex_mode": "none", "columns": columns,
            "horizontal_spacing": "8px", "padding": "5px 10px 5px 10px", "background_style": "cus-0"}
