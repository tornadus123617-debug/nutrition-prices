#!/usr/bin/env python3
"""Обновляет prices.json реальными ценами через CLI ru-marketplace-mcp.

Пайплайн:
  * опрашивает только включённые источники, каждый — в своём потоке;
  * каждый вызов CLI ограничен таймаутом, зависший процесс убивается вместе с деревом;
  * после 3 технических ошибок подряд источник отключается до конца прогона;
  * общий бюджет времени ограничен, чтобы не зависеть от числа «зависаний»;
  * результаты валидируются, prices.json пишется атомарно.

Зависимости: Python 3.10+ и uv/uvx. Пакет CLI ставится/кэшируется через uvx.
Для источника pyaterochka нужен запущенный Chrome scraping-профиля:
    uvx ru-marketplace-mcp browser start --hidden
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
DEFAULT_OUTPUT = ROOT / "prices.json"
MARKETPLACE_REQUIREMENT = "ru-marketplace-mcp==3.1.1"

# Названия и цвета взяты из палитры прототипа NutritionPlanner PRO.
ALL_STORES: dict[str, dict[str, str]] = {
    "pyaterochka": {"name": "Пятёрочка", "color": "#C75B5B"},
    "magnit": {"name": "Магнит", "color": "#B8495A"},
    "auchan": {"name": "Ашан", "color": "#C75B3D"},
    "dixy": {"name": "Дикси", "color": "#B43F4B"},
    "lenta": {"name": "Лента", "color": "#4A7399"},
    "vkusvill": {"name": "ВкусВилл", "color": "#6B8A4E"},
}

# Проверены smoke-тестом 23.12.2026. Dixy (timeout), Lenta (HTTP 403) и
# VkusVill (anti-bot 401) не включены: они не дали ни одной цены.
DEFAULT_STORES = ["pyaterochka", "magnit", "auchan"]

# Базовая единица/подпись: 28 исходных продуктов ТЗ + 20 новых в 0.8.0 + 22 бюджетных в 0.12.0 (всего 70).
PRODUCTS: list[dict[str, Any]] = [
    {"id": "oat_flakes", "name": "Овсяные хлопья", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "blueberries", "name": "Черника", "unit": 100, "unitLabel": "уп. 100г"},
    {"id": "milk_2_5", "name": "Молоко 2.5%", "unit": 1000, "unitLabel": "уп. 1л"},
    {"id": "chicken_breast", "name": "Куриная грудка", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "buckwheat", "name": "Гречка", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "broccoli", "name": "Брокколи", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "salmon", "name": "Лосось", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "quinoa", "name": "Киноа", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "spinach", "name": "Шпинат", "unit": 100, "unitLabel": "уп. 100г"},
    {"id": "eggs", "name": "Яйцо куриное", "unit": 500, "unitLabel": "уп. 10шт"},
    {"id": "wholegrain_bread", "name": "Хлеб цельнозерновой", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "tomato", "name": "Помидор", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "cottage_cheese_5", "name": "Творог 5%", "unit": 200, "unitLabel": "уп. 200г"},
    {"id": "banana", "name": "Банан", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "natural_yogurt", "name": "Йогурт натуральный", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "apple", "name": "Яблоко", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "almonds", "name": "Миндаль", "unit": 100, "unitLabel": "уп. 100г"},
    {"id": "honey", "name": "Мёд", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "olive_oil", "name": "Масло оливковое", "unit": 500, "unitLabel": "уп. 500мл"},
    {"id": "potato", "name": "Картофель", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "beef", "name": "Говядина", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "pasta", "name": "Паста", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "white_rice", "name": "Рис белый", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "pikeperch", "name": "Судак", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "cod", "name": "Треска", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "carrot", "name": "Морковь", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "cucumber", "name": "Огурец", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "flour", "name": "Мука", "unit": 2000, "unitLabel": "уп. 2кг"},
    {"id": "pollock", "name": "Минтай", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "lentils", "name": "Чечевица", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "chickpeas", "name": "Нут", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "cabbage", "name": "Капуста белокочанная", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "onion", "name": "Лук репчатый", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "bell_pepper", "name": "Перец болгарский", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "zucchini", "name": "Кабачки", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "champignons", "name": "Шампиньоны", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "beets", "name": "Свёкла", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "garlic", "name": "Чеснок", "unit": 100, "unitLabel": "уп. 100г"},
    {"id": "kefir", "name": "Кефир 2.5%", "unit": 1000, "unitLabel": "уп. 1л"},
    {"id": "sour_cream", "name": "Сметана 15%", "unit": 300, "unitLabel": "уп. 300г"},
    {"id": "butter", "name": "Масло сливочное 82.5%", "unit": 180, "unitLabel": "уп. 180г"},
    {"id": "cheese", "name": "Сыр Российский", "unit": 200, "unitLabel": "уп. 200г"},
    {"id": "walnuts", "name": "Грецкий орех", "unit": 100, "unitLabel": "уп. 100г"},
    {"id": "orange", "name": "Апельсины", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "millet", "name": "Пшено", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "bulgur", "name": "Булгур", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "sunflower_oil", "name": "Масло подсолнечное", "unit": 1000, "unitLabel": "уп. 1л"},
    {"id": "green_beans", "name": "Фасоль стручковая", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "chicken_thighs", "name": "Куриные бёдра", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "chicken_drumsticks", "name": "Куриные голени", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "chicken_liver", "name": "Куриная печень", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "turkey_mince", "name": "Фарш индейки", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "pork_shoulder", "name": "Свинина (лопатка)", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "mackerel", "name": "Скумбрия", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "herring", "name": "Сельдь", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "canned_tuna", "name": "Тунец консервированный", "unit": 185, "unitLabel": "уп. 185г"},
    {"id": "canned_beans", "name": "Фасоль консервированная", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "pearl_barley", "name": "Перловая крупа", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "tomato_paste", "name": "Томатная паста", "unit": 250, "unitLabel": "уп. 250г"},
    {"id": "canned_corn", "name": "Кукуруза консервированная", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "green_peas", "name": "Зелёный горошек", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "frozen_vegetable_mix", "name": "Овощная смесь", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "sauerkraut", "name": "Капуста квашеная", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "pickles", "name": "Огурцы солёные", "unit": 500, "unitLabel": "уп. 500г"},
    {"id": "pears", "name": "Груша", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "mandarins", "name": "Мандарины", "unit": 1000, "unitLabel": "уп. 1кг"},
    {"id": "peanuts", "name": "Арахис", "unit": 200, "unitLabel": "уп. 200г"},
    {"id": "rye_bread", "name": "Хлеб ржаной", "unit": 400, "unitLabel": "уп. 400г"},
    {"id": "lavash", "name": "Лаваш", "unit": 250, "unitLabel": "уп. 250г"},
    {"id": "cornmeal", "name": "Кукурузная крупа", "unit": 1000, "unitLabel": "уп. 1кг"},
]

DEFAULT_RELEVANT_UNITS = {"kg", "l"}
RELEVANCE_RULES: dict[str, dict[str, Any]] = {
    "oat_flakes": {
        "require": r"хлопь|геркулес",
        "exclude": r"мюсли|каш[аиу]|печен|батончик|хлеб|мук[аи]|молок|напиток|клюкв|яблок|малин|земляник|шоколад|м[её]д|плов|вермишел",
    },
    "blueberries": {
        "require": r"черник",
        "exclude": r"йогурт|творог|творож|биойогурт|коктейл|мороженое|пломбир|эскимо|нектар|сок|сырок|батончик|печен|конфет|шоколад|корм|бад|таблет|водк|напиток|конфитюр|варенье|джем|цикорий|пюре|прот[её]рт|протерт|с сахаром|добавлением сахара|ягодн|смузи|скир|каша|мюсли|овсян|морс|десерт|кисломолоч|маффин|донат|тарт|детск|пудинг|мусс|торт|пирож|пирог|еклер|капкейк|вафл|блин",
    },
    "milk_2_5": {
        "require": r"молок.*2[.,]5\s*%",
        "exclude": r"сгущ|сух|каш|шоколад|сок|коктейл|йогурт|сметан|творог|сыр|морожен|растительн|соев|овсян|миндальн|кокос|безлактозн|топлен|концентрат|смесь",
    },
    "chicken_breast": {
        "require": r"грудк|филе грудки|филе курин|филе цыплят|филе цыплёнка|филе цыпленка",
        "exclude": r"индейк|бедр|голен|крыл|тушк|набор|фарш|котлет|колбас|сосиск|купат|кляр|паниров|копчен|копчён|варено|варен|вялен|солен|шашлык|полуфабрикат|бульон|суп|пельмен|манты|пирог|салат",
    },
    "buckwheat": {
        "require": r"греч",
        "exclude": r"зел[её]н|пюре|рагу|суп|котлет|хлеб|мук[аи]|батончик|печен|хлопья|мюсли|вермишел|лапша|каша|детск|молок|напиток|чипс|соус|семен|пророст|овсян|рисов",
    },
    "broccoli": {
        "require": r"брокколи",
        "exclude": r"цветн|смес|суп|пюре|котлет|галет|детск|игруш|набор|палочк|хлеб|чипс|салат|соус|печен|паста|мук[аи]|запекан|сырн|пицц|вареник",
    },
    "salmon": {
        "require": r"лосос|с[её]мг",
        "exclude": r"икр|сельд|а-ля|а ля|корм|кошк|собак|консерв|паштет|риет|суп|салат|пицц|суши|ролл|чипс|палочк|маринов|копчен|копчён|вялен|детск|пюре|рублен|подкопч|огурц|кляр|паниров|корочк|котлет|треугольник|паста|фарш|тефтел|шарик|рулет",
    },
    "quinoa": {
        "require": r"киноа",
        "exclude": r"булгур|смесь|ассорти|гарнир|полб|плов|пюре|детск|крисп|рис|овес|амарант|салат|хлеб|мук[аи]|батончик|овощ|котлет",
    },
    "spinach": {
        "require": r"шпинат",
        "exclude": r"смесь|салатн|салат|смузи|вермишел|макарон|паст|галет|вареник|творож|сыр|йогурт|котлет|омлет|соус|напиток|печен|хлеб|чипс|порош|консерв|солен|маринов|детск|пюре|сок|крем|паштет|набор|свинин|сало|шницель|корм|кошк|собак|желе|улитк|семен",
    },
    "eggs": {
        "require": r"яйц",
        "exclude": r"перепел|страус|майонез|порош|меланж|пастериз|жидк|печен|салат|сэндвич|бутерброд|омлет|глазун|набор|пасх|шоколад|игруш|альбум|спортпит|протеин|корм|бульон|лапш|макарон|творог|сыр",
        "units": {"kg", "pcs"},
    },
    "wholegrain_bread": {
        "require": r"хлеб.*цельнозерн",
        "exclude": r"лаваш|пита|хлебц|мук[аи]|хлопь|сухар|гренк|чипс|панир|батончик|печен|тост|кекс|торт|булоч|сдоб|пицц|сэндвич|галет|крекер|вафл|крамбл",
    },
    "tomato": {
        "require": r"томат|помидор",
        "exclude": r"паст|кетчуп|соус|сок|консерв|маринов|солен|вялен|сушен|пюре|суп|смузи|чипс|снэк|семен|рассад|аджик|лечо|десерт|конфет|мармелад|хлеб|пицц|салатн|приправ|специ|порош|таблет|бад",
    },
    "cottage_cheese_5": {
        "require": r"творог.*(?<![\d.,])5\s*%",
        "exclude": r"творожок|творожн|сыр|малин|ежевик|персик|вишн|изюм|кураг|орех|злак|м[её]д|карамел|шоколад|варен|сгущ|сливк|зерно|крем|кекс|печен|пирог|вареник|блин|паста|мусс|десерт|детск|для детей|наполнител",
    },
    "banana": {
        "require": r"банан",
        "exclude": r"нектар|сок|напиток|коктейл|смузи|йогурт|биолакт|биойогурт|творог|творож|сырок|десерт|пюре|сушен|сушёные|вялен|чипс|печен|пирож|торт|булоч|шоколад|конфет|мармелад|батончик|мюсли|овсян|каша|молоко|соев|протеин|пудинг|блин|топпинг|сироп|варенье|джем|витамин|жевательн|мороженое|смесь|снэк|крем|продукт|кисломолоч|актимуно|детск|вафл",
    },
    "natural_yogurt": {
        "require": r"(йогурт|биойогурт).*(натуральн|классическ|греческ|термостатн|без добавок|без сахара)|^(йогурт|биойогурт).*(натуральн|классическ|греческ|термостатн|без добавок|без сахара)",
        "exclude": r"груш|клубник|земляник|малин|черник|голубик|ежевик|персик|абрикос|манго|банан|злак|мюсли|печень|вафл|шоколад|карамел|кокос|киви|яблок|вишн|гранат|облепих|кориц|орех|семеч|зернов|лаванд|роз[аеы]|ванил|м[её]д|сироп|джем|наполнител|кусочк|пастой|детск|сахар.*(варен|фрукт)|фруктов|ягодн",
    },
    "apple": {
        "require": r"яблок",
        "exclude": r"чипс|сок|нектар|смузи|слойк|пирог|булоч|штрудел|декоратив|сушен|вялен|пюре|джем|варенье|конфитюр|мармелад|жевательн|карамел|напиток|сидр|уксус|детск|печен|кекс|торт|мусс|йогурт|творог|овсян|мюсли|батончик|шоколад|семеч|косточ|каш|молочн|злаков|фрутонян",
    },
    "almonds": {
        "require": r"миндал",
        "exclude": r"конфет|шоколад|батончик|печен|круассан|торт|пирож|вафл|халв|морожен|напиток|соев|коктейл|колбас|сервелат|сырок|творож|крем|карамел|глазур|солен|соль|паприк|перц|трав|сладк|м[её]д|сахар|десерт|мука|муки",
    },
    "honey": {
        "require": r"м[её]д",
        "exclude": r"медовик|торт|сбитень|сбит|медовый продукт|крем-м[её]д|с розой|лесные ягоды|напиток|пряник|печен|вафл|соус|маринад|уксус|шампун|коктейл|продукт.*медов|медов.*продукт|бинт|пластыр|марл|круассан|мыл|скраб|маск[аи]",
    },
    "olive_oil": {
        "require": r"оливков.*масл|масл.*оливков",
        "exclude": r"чеснок|трав|лимон|перец|чили|косметич",
    },
    "potato": {
        "require": r"картоф",
        "exclude": r"батат|сладк|фри|по-деревенски|по деревенски|запекания|дольк|варен|отварн|очищен|гриль|айдахо|пирож|сырок|марципан|конфет|чипс|суп|смесь|запечен|вакуум|пюре|драник|клецк|лазан|вареник|галет|ветчиной|черри",
    },
    "beef": {
        "require": r"говядин|говяжь",
        "exclude": r"фарш|котлет|печен|почк|сердц|рубец|хвост|язык|мозг|на\s+кост|ребр|ребрышк|сало|бекон|колбас|сосиск|сардел|купат|паштет|пирог|пельмен|манты|хинкал|бульон|суп|борщ|пюре|детск|консерв|тушен|варено|варен|копчен|копчён|вялен|солен|маринад|шашлык|люля|тефтел|полуфабрикат",
    },
    "pasta": {
        "require": r"паста|макарон",
        "exclude": r"томатн|зубн|уплотн|арахис|орехов|шоколад|морепродукт|рыбн|тунц|икр|краб|мидий|кревет|лосос|крем|сыр|какао|косметич|крил|водоросл|чука|cake|кондитер|фисташк|морской солью|десерт|сладк|конфет|альфредо|кафе|куриц|гриб|готов|соус|обед|ужин|лапш|пюре",
    },
    "white_rice": {
        "require": r"\bрис\b",
        "exclude": r"рислинг|вино|шампан|напиток|суп|уха|плов|шоколад|салфетк|декоратив|конфет|пастил|морожен|молоко|мука|каша|хлопья|чипс|хлеб|батончик|соус|уксус|десерт|пудинг|торт|печень|галет|детск|смесь|рисун",
    },
    "pikeperch": {
        "require": r"судак",
        "exclude": r"икр|вялен|отварн|желе|пюре|детск|консерв|щечк",
    },
    "cod": {
        "require": r"треск",
        "exclude": r"печен|икр|панировк|треугольник|наггетс|котлет|фарш|желе|пюре|салат|суп|шампун|кондиционер|консерв|вялен|копчен|копчён|под крабовой|крабовой шапкой|солен",
    },
    "carrot": {
        "require": r"морков",
        "exclude": r"по-корейски|по корейски|салат|смесь|суп|нарезк|палочк|капуст|детск|пюре|сок|консерв|маринов|солен|отварн|варен|чипс|хлеб|печен|кекс|торт|варенье|цукат|сухофрукт|соус|приправ|заправк|лук|сельдер|гриб|огур|кабач|тыкв|картоф",
    },
    "cucumber": {
        "require": r"огурц|огурец|огурчик",
        "exclude": r"маринов|солен|малосол|консерв|корнишон|по-берлински|по берлински|бочков|капуст|салат|смесь|суп|соус|кетчуп|релиш|закуск|нарезк|ассорти|смузи|напиток|чипс|семен|рассад|декоратив|косметик",
    },
    "flour": {
        "require": r"мук",
        "exclude": r"рисовая|кукурузн|овсян|гречнев|ржаная|полбян|спельт|цельнозерн|безглютен|миндальн|соев|кокос|кунжут|коноплян|тыквен|льнян|зародыш|отруб",
    },
    "pollock": {
        "require": "минта",
        "exclude": "икр|печен|печён|фарш|жарен|кляр|маринад|вялен|сушен|сушён|соломк|солен|копчен|копчён|консерв|пюре|суп|салат|котлет|тефтел|палочк|наггет|полуфабрикат|бульон|рублен|формован|шарик|рулет|корм|кошк|собак",
    },
    "lentils": {
        "require": "чечевиц",
        "exclude": "смес|суп|котлет|каш|пюре|салат|гарнир|чипс|хлеб|мук|пельмен|вареник|фрикадел|тефтел|соус|паштет|икр|наггет|снек|печен|батончик|конфет",
    },
    "chickpeas": {
        "require": "\\bнут(?:а|ом|е)?\\b",
        "exclude": "хумус|хуммус|мука|котлет|фалафел|салат|гарнир|суп|чипс|снэк|снек|батончик|конфет|шоколад|печен|вафл|хлопья|каша|пюре|закуск|соус|паста|смес|жарен|запечен|обед|консерв",
    },
    "cabbage": {
        "require": "капуст.*белокочан|белокочан.*капуст",
        "exclude": "квашен|солен|маринов|цветн|брокколи|брюссел|пекин|китай|салат|корейск|смес|семен|пирож|суп|борщ|голубц|шницел|котлет|чипс|хлопья|мук|пюре|детск|консерв",
    },
    "onion": {
        "require": "\\bлук\\b|\\bлука\\b|\\bлуком\\b|\\bлуке\\b",
        "exclude": "зелен|зелён|чипс|сметан|суп|смес|соус|марин|жарен|копчен|копчён|луков|париж|кольц|крекер|печен|хлеб|гренк|бульон|приправ|специ|порош|семен|рассад|севок|батончик|сухар|слойк|порей|батун|шалот|паста|икр|салат|котлет|вареник|пельмен|закуск|снэк|снек",
    },
    "bell_pepper": {
        "require": "перец",
        "exclude": "молот|горошк|черн|чёрн|бел[ыа]|душист|паприк|халапеньо|жгучий|острый|чили|пряност|специ|соус|паста|семен|рассад|фаршир|маринован|солен|сушен|сушён|копч|чеснок|трав|приправ|чипс|снэк|снек|печен|сухар|хлеб|детск|пюре|долма",
    },
    "zucchini": {
        "require": "кабач|цукини",
        "exclude": "икра|пюре|салат|смес|суп|котлет|оладь|закуск|консерв|маринован|солен|аджик|по-корейск|по корейск|гриб|печен|хлеб|мук|чипс|детск|соус|соте|рагу|жарен",
    },
    "champignons": {
        "require": "шампиньон",
        "exclude": "маринован|солен|консерв|сушен|сушён|порош|суп|соус|паштет|пюре|жюльен|смес|вареник|пельмен|пицц|котлет|фарш|набор|закуск|салат|бутерброд|тост|начинк|обжар|жарен|гриль|запечен|икр|чипс|хлеб|печен|рагу|бульон",
    },
    "beets": {
        "require": "свекл|свёкл",
        "exclude": "салат|хрен|борщ|смес|суп|сок|семен|квашен|маринован|печен|котлет|чипс|пюре|детск|икра|набор|смузи|напиток|консерв|чип|сухар|вафл|хлеб|мук|батончик|драже|мармелад|зефир|конфет|шоколад",
    },
    "garlic": {
        "require": "чеснок",
        "exclude": "сушен|сушён|молот|гранул|соль|приправ|соус|маринован|солен|чипс|гренк|сухар|хлеб|печен|колбас|масло|паста|кетчуп|специ|порош|смес|суп|салат|сыр|творог|майонез|котлет|закуск|снэк|снек",
    },
    "kefir": {
        "require": "кефир.*2[.,]5\\s*%",
        "exclude": "молок|йогурт|биойогурт|напиток|ряженк|снежок|кумыс|масло|сыр|творог|смузи|коктейл|шоколад|печен|соус|мороженое|десерт|батончик|фарш|колбас|мясо|цыплен|куриц|суп|окрошк",
    },
    "sour_cream": {
        "require": "сметан.*15\\s*%",
        "exclude": "соус|творог|масло|сметанн.*(соус|крем|начинк)|термост|диет|низкокалор|соя|растительн|кефир|йогурт|сливки|мороженое|напиток|десерт|печен|торт|блин|вареник|пельмен|салат|заправк",
    },
    "butter": {
        "require": "масл.*(?:сливочн|сладкосливочн).*82[.,]5|масл.*82[.,]5.*(?:сливочн|сладкосливочн)",
        "exclude": "растительн|маргар|спред|топлен|какао|арахис|миндальн|шоколад|медов|сыр|паста|крем|соус|кондитер|печен|торт|хлеб|булоч|блин|сырник|котлет|гарнир|овощ|рыб|икр|подсолн|оливков|кукурузн|кокос|пальмов|древесн|вазелин|космет|эфирн|массаж",
    },
    "cheese": {
        "require": "сыр.*российск|российск.*сыр",
        "exclude": "сырн|сырок|творож|плавлен|колбас|сосис|соус|паста|крем|салат|чипс|снэк|снек|порош|суп|пирог|пицц|хачапур|бутерброд|сэндвич|ролл|суши|лазан|макарон|вареник|пельмен|манты|котлет|тефтел|закуск|глазир|шоколад",
    },
    "walnuts": {
        "require": "грецк.*орех|орех.*грецк",
        "exclude": "скорлуп|сыр|торт|печен|конфет|батончик|вафл|шоколад|салат|десерт|мороженое|варенье|джем|сок|напиток|масло|мук|семен|хлеб|кекс|зефир|паста|крем|йогурт|творог|бад|специ|настойк|шербет|гриль|чипс|драже|сгущен|карамел|булоч|пирож|хлопья|каша|смес|мед",
    },
    "orange": {
        "require": "апельсин",
        "exclude": "сок|нектар|напиток|конфет|жевательн|мармелад|шоколад|печен|пирог|торт|варенье|джем|цукат|дольк|сушен|сушён|цедра|ароматизатор|сироп|батончик|чипс|лимонад|морс|пюре|смес|творог|йогурт|желе|крем|смузи|бад|витамин",
    },
    "millet": {
        "require": "пшен[оа]|пшён|пшеном",
        "exclude": "каш|молочн|хлопья|быстр|суп|греч|рис|пшеничн|макарон|мук|сахар|детск|пудинг|запекан|котлет|гарнир|смес|напиток|хлеб|печен|батончик|чипс|конфет|снэк|снек",
    },
    "bulgur": {
        "require": "булгур",
        "exclude": "суп|смес|овощ|готов|плов|котлет|наггет|салат|закуск|печен|пирог|мук|хлеб|чипс|сухар|20 минут",
    },
    "sunflower_oil": {
        "require": "(?:подсолнечн|подсолнух).*масл|масл.*подсолнечн",
        "exclude": "оливков|кукурузн|соев|рапсов|арахис|какао|эфирн|косметич|маск|крем|детск|аромат|с добавлением.*оливков|салат|заправк|майонез|соус|жмых|шрот|семечк|семена|халва|консерв|тунец|сардин|кильк|печен|торт|печенье|попкорн",
    },
    "green_beans": {
        "require": "фасол.*стручк|стручк.*фасол",
        "exclude": "смес|суп|закуск|салат|консерв|маринов|солен|запечен|жарен|гриль|аджик|паштет|пюре|соус|котлет|вареник|пельмен",
    },
    "chicken_thighs": {
        "require": "бедр.*(кури|цыпл|бройлер)|(?:кури|цыпл|бройлер).*бедр",
        "exclude": "фарш|котлет|колбас|сосиск|купат|маринад|шашлык|копчен|копчён|варено|варен|вялен|солен|полуфабрикат|бульон|суп|пельмен|манты|пирог|салат|паштет|консерв|крем|соус|приправ|специ|набор|кляр|панир|бекон|голен|крыл|шея|шейк",
    },
    "chicken_drumsticks": {
        "require": "голен.*(кури|цыпл|бройлер)|(?:кури|цыпл|бройлер).*голен",
        "exclude": "фарш|котлет|колбас|сосиск|купат|маринад|шашлык|копчен|копчён|варено|варен|вялен|солен|полуфабрикат|бульон|суп|пельмен|манты|пирог|салат|паштет|консерв|крем|соус|приправ|специ|набор|кляр|панир|бекон|бедр|крыл|шея|шейк",
    },
    "chicken_liver": {
        "require": "печен[ьи].*(кури|цып|бройлер)|(?:кури|цыпл|бройлер).*печен[ьи]",
        "exclude": "паштет|корм|кошк|собак|сухарик|пельмен|котлет|варено|копчен|маринов|панир|фарш",
    },
    "turkey_mince": {
        "require": "фарш.*индейк|индейк.*фарш",
        "exclude": "котлет|пельмен|колбас|сосиск|купат|тефтел|фрикадел|полуфабрикат",
    },
    "pork_shoulder": {
        "require": "(лопатк|мясо|мякоть|шейк).*свин|свин.*(лопатк|мякоть|шейк)",
        "exclude": "фарш|котлет|колбас|сосиск|купат|маринад|шашлык|копчен|копчён|варено|варен|вялен|солен|полуфабрикат|бульон|суп|пельмен|манты|пирог|салат|паштет|консерв|соус|приправ|специ|набор|кляр|панир|бекон|ребр|голен|бедр|крыл",
    },
    "mackerel": {
        "require": "скумбри",
        "exclude": "копчен|копчён|прян|масл|томатн|соус|консерв|паштет|салат|суп|пицц|суш|вялен|маринов|заливк|фарш|котлет|риет|детск|набор|салатн|икр",
    },
    "herring": {
        "require": "сельд",
        "exclude": "копчен|копчён|пресерв|консерв|салат|суп|пицц|маринов|фарш|котлет|риет|детск|набор|салатн|икр",
    },
    "canned_tuna": {
        "require": "тунец|тунц",
        "exclude": "салат|суп|паштет|консерв|макрел|детск|набор|корм|кошк|собак|тефтел|котлет|соус|паста",
    },
    "canned_beans": {
        "require": "фасол",
        "exclude": "стручк|зелё?н|зелен|суш|мук|суп|паштет|салат|соус|набор|котлет|фарш|чипс|семен",
    },
    "pearl_barley": {
        "require": "перлов",
        "exclude": "суп|каша|котлет|гарнир|полуфабрикат|смесь|овощ",
    },
    "tomato_paste": {
        "require": "паст.*томат|томат.*паст",
        "exclude": "зубн|суп|соус|кетчуп|лапш|макарон",
    },
    "canned_corn": {
        "require": "кукуруз",
        "exclude": "крупа|мук|палочк|хлопья|крахмал|масло|сухарик|стебли|суп|салат|чипс|корм|детск|пюре",
    },
    "green_peas": {
        "require": "горош",
        "exclude": "сух|мука|каша|суп|котлет|набор|смесь|детск|пюре|хлеб|чипс|соус|салат",
    },
    "frozen_vegetable_mix": {
        "require": "смесь.*овощ|овощ.*смесь",
        "exclude": "суп|соус|приправ|бульон|детск|пюре|набор.*спец|котлет|фарш|салат|марин",
    },
    "sauerkraut": {
        "require": "капуст.*квашен|квашен.*капуст",
        "exclude": "цветн|брокколи|морск|салат|суп|голубц|вареник|печен|пирог",
    },
    "pickles": {
        "require": "огурц.*(солен|маринован)|(солен|маринован).*огурц",
        "exclude": "салат|суп|соус|топпинг|чипс|набор|икр",
    },
    "pears": {
        "require": "груш",
        "exclude": "сок|нектар|напиток|сидр|пюре|детск|чипс|сушен|вялен|джем|варенье|конфитюр|шоколад|карамел|мармелад|батончик|овсян|мюсли|йогурт|творог|каша|пирог|булоч|торт|мусс|морожен|консерв|ликер|настойка|бальзам",
    },
    "mandarins": {
        "require": "мандарин",
        "exclude": "сок|нектар|напиток|газирован|конфет|шоколад|мармелад|желе|пюре|детск|йогурт|творог|торт|пирож|кекс|батончик|вафл|морожен|сушен|цукат|сироп|варенье|джем|конфитюр|аромат|масло|свеча",
    },
    "peanuts": {
        "require": "арахис",
        "exclude": "конфет|шоколад|паста|снэк|батончик|халв|козинак|печен|торт|морожен|масло|напиток|коктейл|протеин|бад|корм|собак|кошк|вафл|карамел|глазур|сметан|зелень|говядин|том|сыр|васаби|кревет|краб|чили|бекон|лук|джем|варенье|мюсли|мед|мёд|сгущен|фрукт|ягод|изюм|курага|семечк|тыкв|кунжут|кешью|фундук|миндал|вкус|специ|солен|солён|жарен|оболочк|глазур|паприк|чили|трав|раков|укроп",
    },
    "rye_bread": {
        "require": "хлеб.*(ржан|ржано|бородин|дарниц|украинск)|(ржан|бородин|дарниц|украинск).*хлеб",
        "exclude": "сухар|гренк|чипс|панир|батончик|печен|тост|кекс|торт|булоч|сдоб|пицц|сэндвич|галет|крекер|вафл|лаваш|пита|хлопь|мук",
    },
    "lavash": {
        "require": "лаваш",
        "exclude": "чипс|сухар|хлебц|печен|торт|пирог|мук|сэндвич|соус|приправ|специ",
    },
    "cornmeal": {
        "require": "круп.*кукуруз|кукурузн.*круп|полент",
        "exclude": "палочк|хлопья|мук|крахмал|суп|каша|детск|каш",
    },

}

# Алкоголь иногда попадает в выдачу по продуктовым запросам (например,
# «медовуха вишня-банан» в Магните на запрос «Банан»). Он не является
# заменой ни одному товару каталога, поэтому отсекается для всех позиций.
UNIVERSAL_EXCLUDE = (
    r"медовух|алкогол|\bпивн|\bпив[оа]\b|\bвинн|\bвин[оа]\b|сидр|лик[её]р|"
    r"наливк|настойк|\bджин\b|\bром\b|ромов|виски|коньяк|бренди|сангри|глинтвейн"
)

# Уточнённые поисковые запросы для магазинов, где исходное название товара
# даёт слишком шумную выдачу. Ключ — (store_id, product_id).
QUERY_OVERRIDES: dict[tuple[str, str], str] = {
    ("pyaterochka", "pasta"): "макароны",
    ("magnit", "pasta"): "макароны",
    ("auchan", "pasta"): "макароны",
    ("magnit", "white_rice"): "рис круглозерный",
}


PRINT_LOCK = threading.Lock()


def log(message: str) -> None:
    with PRINT_LOCK:
        print(message, flush=True)


class FetchError(RuntimeError):
    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def positive_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number <= 0:
        return None
    return number


def find_uvx() -> str:
    override = os.environ.get("UVX_BIN")
    if override:
        if Path(override).exists():
            return override
        raise RuntimeError(f"UVX_BIN указывает на несуществующий файл: {override}")
    found = shutil.which("uvx")
    if found:
        return found
    suffix = ".exe" if os.name == "nt" else ""
    candidates = [
        Path.home() / ".local" / "bin" / f"uvx{suffix}",
        Path.home() / ".cargo" / "bin" / f"uvx{suffix}",
    ]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    raise RuntimeError("uvx не найден. Установите uv: https://docs.astral.sh/uv/")


def parse_stores(raw: str) -> list[str]:
    value = raw.strip()
    if value.lower() == "all":
        stores = list(ALL_STORES)
    else:
        stores = [part.strip() for part in value.split(",") if part.strip()]
    unknown = [store for store in stores if store not in ALL_STORES]
    if unknown:
        raise ValueError(f"Неизвестные источники: {', '.join(unknown)}")
    if not stores:
        raise ValueError("Список источников пуст")
    # Убираем дубли, сохраняя порядок.
    return list(dict.fromkeys(stores))


def kill_tree(proc: subprocess.Popen[bytes]) -> None:
    """Убить процесс CLI и всех его потомков (включая Chrome-хелперы)."""
    if proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
                check=False,
            )
        else:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass


def fetch_query(
    uvx: str,
    query: str,
    store_id: str,
    *,
    timeout: float,
    limit: int,
    raw_file: Path | None = None,
) -> tuple[dict[str, Any], float]:
    """Один запрос compare CLI с жёстким таймаутом. Возвращает (json, seconds)."""
    cmd = [
        uvx,
        MARKETPLACE_REQUIREMENT,
        "compare",
        query,
        "--sources",
        store_id,
        "--format",
        "json",
        "--in-stock-only",
        "--limit",
        str(limit),
        "--sort-by",
        "unit_price",
    ]
    env = os.environ.copy()
    env.setdefault("NO_COLOR", "1")
    popen_kwargs: dict[str, Any] = {
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "env": env,
    }
    if os.name == "nt":
        popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    else:
        popen_kwargs["start_new_session"] = True

    started = time.monotonic()
    proc = subprocess.Popen(cmd, **popen_kwargs)
    timed_out = False
    try:
        try:
            out_b, err_b = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            kill_tree(proc)
            try:
                out_b, err_b = proc.communicate(timeout=8)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                except Exception:
                    pass
                try:
                    out_b, err_b = proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    out_b, err_b = b"", b""
    finally:
        elapsed = time.monotonic() - started

    out = (out_b or b"").decode("utf-8-sig", errors="replace")
    err = (err_b or b"").decode("utf-8-sig", errors="replace")
    if raw_file is not None:
        raw_file.parent.mkdir(parents=True, exist_ok=True)
        raw_file.write_text(out or err, encoding="utf-8")

    if timed_out:
        raise FetchError("timeout", f"нет ответа за {timeout:g} с; процесс остановлен")
    if proc.returncode != 0:
        tail = " | ".join(line.strip() for line in err.splitlines()[-3:] if line.strip())
        raise FetchError("exit_code", f"CLI завершился с кодом {proc.returncode}: {tail or 'без stderr'}")
    try:
        data = json.loads(out)
    except json.JSONDecodeError as exc:
        snippet = " ".join(out.split())[:240]
        raise FetchError("bad_json", f"CLI вернул не JSON ({exc}); начало ответа: {snippet!r}") from exc
    if not isinstance(data, dict):
        raise FetchError("bad_json", "CLI вернул JSON не в виде объекта")
    return data, elapsed


def _normalized_offer(offer: dict[str, Any]) -> dict[str, Any] | None:
    """Привести цены оффера к сопоставимому виду; None — если нет обычной цены."""
    price = positive_float(offer.get("price_rub"))
    if price is None or str(offer.get("price_kind") or "").lower() != "regular":
        return None
    title = str(offer.get("title") or "")
    unit_price = positive_float(offer.get("unit_price_rub"))
    unit = str(offer.get("unit_price_unit") or "").lower()
    quantity = positive_float(offer.get("package_quantity"))
    # Ряд свежих товаров (овощи, фрукты, часть мяса) продаётся «за кг» без
    # package_quantity/unit_price. Цена упаковки тогда и есть цена килограмма.
    if unit_price is None and re.search(r"\(\s*за\s*(?:1\s*)?(?:кг|килограмм)\s*\)", title, re.IGNORECASE):
        unit_price = price
        unit = "kg"
        quantity = 1.0
    return {"price": price, "title": title, "unitPrice": unit_price, "unit": unit, "quantity": quantity}


def extract_offer(
    data: dict[str, Any], store_id: str, product_id: str, query: str
) -> dict[str, Any] | None:
    """Выбрать самый дешёвый РЕЛЕВАНТНЫЙ оффер из data['offers'] и вернуть контракт v2.

    Верхнеуровневый cheapest_comparable у MCP не отсекает другие продукты
    (йогурт вместо черники, риет вместо сёмги), поэтому релевантность
    проверяется здесь по названию и единице измерения. Цена в контракте —
    цена упаковки; для сравнения используется unitPriceRub.
    """
    sources_ok = data.get("sources_ok") or []
    if store_id not in sources_ok:
        outcomes = data.get("source_outcomes") or []
        outcome = next((item for item in outcomes if item.get("source") == store_id), {})
        detail = outcome.get("detail") or outcome.get("status") or "источник не ответил"
        error_code = outcome.get("error_code") or outcome.get("status") or "source_error"
        raise FetchError(str(error_code), str(detail))

    rule = RELEVANCE_RULES.get(product_id)
    if rule is None:
        raise KeyError(f"нет правил релевантности для товара {product_id!r}")

    candidates: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for raw_offer in data.get("offers") or []:
        if not isinstance(raw_offer, dict):
            continue
        normalized = _normalized_offer(raw_offer)
        if normalized is None:
            continue
        title = normalized["title"]
        if re.search(UNIVERSAL_EXCLUDE, title, re.IGNORECASE):
            continue
        if not re.search(rule["require"], title, re.IGNORECASE):
            continue
        if re.search(rule["exclude"], title, re.IGNORECASE):
            continue
        allowed_units = rule.get("units", DEFAULT_RELEVANT_UNITS)
        if normalized["unit"] not in allowed_units:
            continue
        candidates.append((normalized, raw_offer))
    if not candidates:
        return None

    def sort_key(item: tuple[dict[str, Any], dict[str, Any]]) -> tuple[Any, ...]:
        normalized = item[0]
        unit_price = normalized["unitPrice"]
        return (
            unit_price is None,
            unit_price if unit_price is not None else normalized["price"],
            normalized["price"],
            normalized["title"],
        )

    candidates.sort(key=sort_key)
    normalized, chosen = candidates[0]
    price = normalized["price"]
    unit_price = normalized["unitPrice"]
    package_quantity = normalized["quantity"]
    url = chosen.get("url")
    product_id_raw = chosen.get("product_id")
    title = normalized["title"] or query
    return {
        "price": round(price, 2),
        "priceKind": "regular",
        "isComparable": True,
        "title": str(title),
        "productId": str(product_id_raw) if product_id_raw not in (None, "") else None,
        "url": str(url) if isinstance(url, str) and url.startswith(("http://", "https://")) else None,
        "unitPriceRub": round(unit_price, 2) if unit_price is not None else None,
        "unitPriceUnit": normalized["unit"] or None,
        "packageQuantity": round(package_quantity, 6) if package_quantity is not None else None,
    }


def run_store(
    store_id: str,
    products: list[dict[str, Any]],
    *,
    uvx: str,
    args: argparse.Namespace,
    deadline: float | None,
    raw_dir: Path | None,
) -> dict[str, Any]:
    """Последовательно опрашивает магазин; при 3 ошибках подряд отключает его."""
    stats: dict[str, Any] = {
        "store": store_id,
        "requests": 0,
        "answered": 0,
        "offers": 0,
        "empty": 0,
        "errors": 0,
        "timeouts": 0,
        "disabled": False,
        "stoppedByBudget": False,
    }
    offers: dict[str, dict[str, Any]] = {}
    consecutive_errors = 0

    for index, product in enumerate(products, start=1):
        remaining = None if deadline is None else deadline - time.monotonic()
        if remaining is not None and remaining <= 2:
            stats["stoppedByBudget"] = True
            log(f"[{store_id}] общий бюджет времени исчерпан — источник остановлен")
            break
        timeout = args.timeout if remaining is None else min(args.timeout, max(1.0, remaining))
        query = QUERY_OVERRIDES.get((store_id, product["id"]), product["name"])
        raw_file = None
        if raw_dir is not None:
            raw_file = raw_dir / f"{store_id}__{product['id']}.json"
        stats["requests"] += 1
        started = time.monotonic()
        try:
            data, elapsed = fetch_query(
                uvx,
                query,
                store_id,
                timeout=timeout,
                limit=args.limit,
                raw_file=raw_file,
            )
            offer = extract_offer(data, store_id, product["id"], query)
            stats["answered"] += 1
            consecutive_errors = 0
            if offer is None:
                stats["empty"] += 1
                log(f"[{store_id}] {index:02d}/{len(products)} {product['name']}: нет подходящего предложения [{elapsed:.1f} с]")
            else:
                stats["offers"] += 1
                offers[product["id"]] = offer
                unit = ""
                if offer["unitPriceRub"] is not None and offer["unitPriceUnit"]:
                    unit = f", {offer['unitPriceRub']:.2f} ₽/{offer['unitPriceUnit']}"
                log(
                    f"[{store_id}] {index:02d}/{len(products)} {product['name']}: "
                    f"{offer['price']:.2f} ₽{unit} — {offer['title']} [{elapsed:.1f} с]"
                )
        except FetchError as exc:
            stats["errors"] += 1
            if exc.kind == "timeout":
                stats["timeouts"] += 1
            consecutive_errors += 1
            log(f"[{store_id}] {index:02d}/{len(products)} {product['name']}: ОШИБКА ({exc.kind}) {exc} [{time.monotonic() - started:.1f} с]")
            if consecutive_errors >= args.breaker:
                stats["disabled"] = True
                log(f"[{store_id}] {consecutive_errors} ошибок подряд — источник отключён до конца прогона")
                break
        except Exception as exc:  # защита от неожиданных ошибок одного магазина
            stats["errors"] += 1
            consecutive_errors += 1
            log(f"[{store_id}] {index:02d}/{len(products)} {product['name']}: НЕОЖИДАННАЯ ОШИБКА {exc!r}")
            if consecutive_errors >= args.breaker:
                stats["disabled"] = True
                log(f"[{store_id}] {consecutive_errors} ошибок подряд — источник отключён до конца прогона")
                break
        if index < len(products) and (deadline is None or time.monotonic() + 2 < deadline):
            time.sleep(0.2)

    return {"store": store_id, "offers": offers, "stats": stats}


def build_snapshot(
    requested_stores: list[str],
    offers_by_store: dict[str, dict[str, dict[str, Any]]],
    products: list[dict[str, Any]],
) -> dict[str, Any]:
    working_stores = [sid for sid in requested_stores if offers_by_store.get(sid)]
    output_products: list[dict[str, Any]] = []
    for product in products:
        product_offers: dict[str, dict[str, Any]] = {}
        prices: dict[str, float] = {}
        for store_id in working_stores:
            offer = offers_by_store.get(store_id, {}).get(product["id"])
            if offer is None:
                continue
            product_offers[store_id] = offer
            prices[store_id] = offer["price"]
        output_products.append(
            {
                "id": product["id"],
                "name": product["name"],
                "unit": product["unit"],
                "unitLabel": product["unitLabel"],
                "prices": prices,
                "offers": product_offers,
            }
        )

    products_with_prices = sum(1 for item in output_products if item["prices"])
    offers_total = sum(len(item["offers"]) for item in output_products)
    return {
        "version": 2,
        "updatedAt": utc_now(),
        "currency": "RUB",
        "stores": [
            {"id": sid, "name": ALL_STORES[sid]["name"], "color": ALL_STORES[sid]["color"]}
            for sid in working_stores
        ],
        "coverage": {
            "productsTotal": len(output_products),
            "productsWithPrices": products_with_prices,
            "offersTotal": offers_total,
            "storesTotal": len(working_stores),
        },
        "products": output_products,
    }


def validate_snapshot(data: dict[str, Any], products: list[dict[str, Any]]) -> list[str]:
    errors: list[str] = []
    if data.get("version") != 2:
        errors.append("version должен быть 2")
    if data.get("currency") != "RUB":
        errors.append("currency должен быть RUB")
    if not isinstance(data.get("updatedAt"), str) or not data["updatedAt"].endswith("Z"):
        errors.append("updatedAt должен быть ISO-временем UTC (…Z)")

    store_ids = [item.get("id") for item in data.get("stores", []) if isinstance(item, dict)]
    if len(store_ids) != len(set(store_ids)):
        errors.append("stores содержит дубли")
    for store_id in store_ids:
        if store_id not in ALL_STORES:
            errors.append(f"неизвестный магазин в stores: {store_id}")

    out_products = data.get("products")
    if not isinstance(out_products, list) or len(out_products) != len(products):
        errors.append(f"ожидалось {len(products)} продуктов")
        return errors

    expected_ids = [item["id"] for item in products]
    actual_ids = [item.get("id") if isinstance(item, dict) else None for item in out_products]
    if actual_ids != expected_ids:
        errors.append("порядок/состав id продуктов не совпадает с каталогом")

    for product, expected in zip(out_products, products):
        if not isinstance(product, dict):
            errors.append(f"{expected['id']}: продукт не объект")
            continue
        pid = product.get("id", expected["id"])
        if product.get("name") != expected["name"]:
            errors.append(f"{pid}: неверное имя")
        if product.get("unit") != expected["unit"] or product.get("unitLabel") != expected["unitLabel"]:
            errors.append(f"{pid}: неверные unit/unitLabel")
        prices = product.get("prices")
        offers = product.get("offers")
        if not isinstance(prices, dict) or not isinstance(offers, dict):
            errors.append(f"{pid}: prices/offers должны быть объектами")
            continue
        if set(prices) != set(offers):
            errors.append(f"{pid}: ключи prices и offers не совпадают")
        for store_id, price in prices.items():
            if store_id not in store_ids:
                errors.append(f"{pid}: цена от магазина вне stores: {store_id}")
            if positive_float(price) is None:
                errors.append(f"{pid}/{store_id}: цена должна быть положительным числом")
            offer = offers.get(store_id) or {}
            if offer.get("price") != price:
                errors.append(f"{pid}/{store_id}: price в offers не совпадает с prices")
            if offer.get("priceKind") != "regular":
                errors.append(f"{pid}/{store_id}: неожиданный priceKind={offer.get('priceKind')!r}")
            if offer.get("url") is not None and not str(offer["url"]).startswith(("http://", "https://")):
                errors.append(f"{pid}/{store_id}: некорректный url")
            if offer.get("unitPriceRub") is not None and positive_float(offer["unitPriceRub"]) is None:
                errors.append(f"{pid}/{store_id}: некорректный unitPriceRub")

    coverage = data.get("coverage") or {}
    expected_products_with = int(coverage.get("productsWithPrices", -1))
    actual_products_with = sum(1 for item in out_products if isinstance(item, dict) and item.get("prices"))
    if expected_products_with != actual_products_with:
        errors.append("coverage.productsWithPrices не совпадает с фактическим числом")
    if coverage.get("productsTotal") != len(out_products):
        errors.append("coverage.productsTotal не совпадает")
    if coverage.get("storesTotal") != len(store_ids):
        errors.append("coverage.storesTotal не совпадает")
    if coverage.get("offersTotal") != sum(len(item.get("offers") or {}) for item in out_products if isinstance(item, dict)):
        errors.append("coverage.offersTotal не совпадает")
    return errors


def write_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8", newline="\n")
    os.replace(tmp, path)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_stores = os.environ.get("PRICE_STORES") or ",".join(DEFAULT_STORES)
    parser = argparse.ArgumentParser(description="Обновление prices.json через ru-marketplace-mcp")
    parser.add_argument("--stores", default=default_stores, help="id магазинов через запятую, либо all")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="куда записать prices.json")
    parser.add_argument("--timeout", type=float, default=25.0, help="таймаут одного запроса, секунд (по умолчанию 25)")
    parser.add_argument("--max-seconds", type=float, default=840.0, help="общий бюджет прогона, секунд; 0 — без ограничения (по умолчанию 840)")
    parser.add_argument("--breaker", type=int, default=3, help="сколько ошибок подряд отключают магазин (по умолчанию 3)")
    parser.add_argument("--limit", type=int, default=20, help="сколько предложений запрашивать у магазина (1–20)")
    parser.add_argument("--min-products", type=int, default=20, help="минимально допустимое число товаров с ценой для публикации")
    parser.add_argument("--min-stores", type=int, default=2, help="минимально допустимое число магазинов с ценами для публикации")
    parser.add_argument("--raw-dir", type=Path, default=None, help="сохранить сырые JSON-ответы источников в каталог")
    parser.add_argument("--report", type=Path, default=None, help="путь для машиночитаемого отчёта о прогоне")
    parser.add_argument("--smoke-products", type=int, default=0, help="отладка: ограничить число товаров первыми N (не для публикации)")
    args = parser.parse_args(argv)
    if not (1 <= args.limit <= 20):
        parser.error("--limit должен быть от 1 до 20")
    if args.timeout <= 0 or args.max_seconds < 0:
        parser.error("--timeout должен быть > 0, --max-seconds >= 0")
    if args.breaker < 1:
        parser.error("--breaker должен быть >= 1")
    try:
        args.store_list = parse_stores(args.stores)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass
    args = parse_args(argv)
    try:
        uvx = find_uvx()
    except RuntimeError as exc:
        print(f"ОШИБКА: {exc}", file=sys.stderr)
        return 1

    selected_products = PRODUCTS[: args.smoke_products] if args.smoke_products else PRODUCTS
    if not selected_products:
        print("ОШИБКА: пустой список продуктов", file=sys.stderr)
        return 1
    if args.smoke_products:
        print(f"РЕЖИМ ОТЛАДКИ: только {len(selected_products)} товаров из {len(PRODUCTS)}; результат не для публикации")

    started_iso = utc_now()
    started = time.monotonic()
    deadline = started + args.max_seconds if args.max_seconds > 0 else None
    print(f"Старт: {started_iso}; магазины: {', '.join(args.store_list)}; товаров: {len(selected_products)}")
    print(f"CLI: {uvx} {MARKETPLACE_REQUIREMENT}; таймаут запроса: {args.timeout:g} с; бюджет: {args.max_seconds:g} с")

    raw_dir = args.raw_dir
    if raw_dir is not None:
        raw_dir.mkdir(parents=True, exist_ok=True)

    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(args.store_list)) as pool:
        future_map = {
            pool.submit(
                run_store,
                store_id,
                selected_products,
                uvx=uvx,
                args=args,
                deadline=deadline,
                raw_dir=raw_dir,
            ): store_id
            for store_id in args.store_list
        }
        for future in concurrent.futures.as_completed(future_map):
            store_id = future_map[future]
            try:
                results.append(future.result())
            except Exception as exc:  # сбой самого потока — не роняем остальные магазины
                log(f"[{store_id}] поток магазина завершился с ошибкой: {exc!r}")
                results.append(
                    {
                        "store": store_id,
                        "offers": {},
                        "stats": {
                            "store": store_id,
                            "requests": 0,
                            "answered": 0,
                            "offers": 0,
                            "empty": 0,
                            "errors": 1,
                            "timeouts": 0,
                            "disabled": True,
                            "stoppedByBudget": False,
                        },
                    }
                )

    results_by_store = {item["store"]: item for item in results}
    offers_by_store = {sid: results_by_store.get(sid, {}).get("offers", {}) for sid in args.store_list}
    stats_by_store = {item["store"]: item["stats"] for item in results}
    snapshot = build_snapshot(args.store_list, offers_by_store, selected_products)
    validation_errors = validate_snapshot(snapshot, selected_products)
    elapsed = time.monotonic() - started

    print("\n=== ИТОГ ПО МАГАЗИНАМ ===")
    for sid in args.store_list:
        stat = stats_by_store.get(sid, {})
        state = "ОТКЛЮЧЁН" if stat.get("disabled") else ("бюджет" if stat.get("stoppedByBudget") else "ок")
        print(
            f"{sid:12} {state:8} запросов={stat.get('requests', 0):2d} "
            f"с ценой={stat.get('offers', 0):2d} пусто={stat.get('empty', 0):2d} "
            f"ошибок={stat.get('errors', 0):2d} таймаутов={stat.get('timeouts', 0):2d}"
        )

    coverage = snapshot["coverage"]
    print(f"Покрытие: {coverage['productsWithPrices']}/{coverage['productsTotal']} товаров, "
          f"{coverage['offersTotal']} предложений, {coverage['storesTotal']} магазинов; {elapsed:.1f} с")

    report: dict[str, Any] = {
        "startedAt": started_iso,
        "finishedAt": utc_now(),
        "elapsedSeconds": round(elapsed, 2),
        "storesRequested": args.store_list,
        "stats": [stats_by_store[sid] for sid in args.store_list if sid in stats_by_store],
        "coverage": coverage,
        "validationErrors": validation_errors,
        "output": str(args.output),
    }
    if args.report is not None:
        write_atomic(args.report, json.dumps(report, ensure_ascii=False, indent=2) + "\n")

    ok = True
    if validation_errors:
        ok = False
        print("ОШИБКИ ВАЛИДАЦИИ:")
        for error in validation_errors:
            print(f"  - {error}")
    if coverage["storesTotal"] < args.min_stores:
        ok = False
        print(f"ОШИБКА: магазинов с ценами {coverage['storesTotal']} < минимально допустимого {args.min_stores}")
    if coverage["productsWithPrices"] < args.min_products:
        ok = False
        print(f"ОШИБКА: товаров с ценами {coverage['productsWithPrices']} < минимально допустимого {args.min_products}")

    if not ok:
        print("prices.json НЕ обновлён: результаты не прошли порог качества.")
        return 2

    text = json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n"
    write_atomic(args.output, text)
    print(f"OK: записан {args.output} ({len(text.encode('utf-8'))} байт)")
    print(f"Время обновления (UTC): {snapshot['updatedAt']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
