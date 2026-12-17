// LuxAlgo Smart Money Concepts, CC BY-NC-SA 4.0.
// Source: https://www.tradingview.com/script/CnB3fSph-Smart-Money-Concepts-LUX/
// JavaScript custom-study port for the local TradingView Charting Library.
var TvIdxSmartMoney = (function () {
  const BULLISH = 1;
  const BEARISH = -1;
  const BULLISH_LEG = 1;
  const BEARISH_LEG = 0;
  const GREEN = "#089981";
  const RED = "#F23645";
  const BLUE = "#2157F3";
  const GRAY = "#878B94";
  const MAX_ORDER_BLOCKS = 20;
  const MAX_FAIR_VALUE_GAPS = 20;
  const ALL = "全部";
  const BOS = "结构突破";
  const CHOCH = "结构转变";

  const plots = [];
  const styles = {};
  const defaultStyles = {};
  const filledAreas = [];
  const filledAreasStyle = {};
  const plotIndex = {};

  function addPlot(id, type, title, defaults, extraStyle) {
    plotIndex[id] = plots.length;
    plots.push({ id, type });
    styles[id] = Object.assign({ title }, extraStyle || {});
    if (defaults) defaultStyles[id] = defaults;
  }

  function addLine(id, title, color, options) {
    const settings = options || {};
    addPlot(id, "line", title, {
      linestyle: settings.linestyle === undefined ? 0 : settings.linestyle,
      linewidth: settings.linewidth || 1,
      plottype: settings.plottype === undefined ? 7 : settings.plottype,
      trackPrice: false,
      transparency: settings.transparency || 0,
      visible: settings.visible === undefined ? true : settings.visible,
      display: 1,
      color,
    }, {
      isHidden: !!settings.isHidden,
      showLast: settings.showLast,
    });
  }

  function addShape(id, title, text, color, shape, size, showLast) {
    addPlot(id, "shapes", title, {
      plottype: shape,
      location: "Absolute",
      color: "rgba(0, 0, 0, 0)",
      textColor: color,
      visible: true,
      display: 1,
    }, { text, size: size || "small", showLast });
  }

  function addFill(id, title, topId, bottomId, color, transparency) {
    filledAreas.push({
      id,
      objAId: topId,
      objBId: bottomId,
      title,
      type: "plot_plot",
      fillgaps: false,
    });
    filledAreasStyle[id] = { color, transparency, visible: true };
  }

  const structureGroups = [
    { key: "internal_bull", title: "内部看涨", color: GREEN, linestyle: 1, labelSize: "tiny", shape: "shape_label_down" },
    { key: "internal_bear", title: "内部看跌", color: RED, linestyle: 1, labelSize: "tiny", shape: "shape_label_up" },
    { key: "swing_bull", title: "摆动看涨", color: GREEN, linestyle: 0, labelSize: "small", shape: "shape_label_down" },
    { key: "swing_bear", title: "摆动看跌", color: RED, linestyle: 0, labelSize: "small", shape: "shape_label_up" },
  ];

  structureGroups.forEach(group => {
    for (let slot = 0; slot < 2; slot += 1) {
      addLine(group.key + "_structure_" + slot, group.title + "结构", group.color, {
        linestyle: group.linestyle,
        linewidth: 1,
      });
    }
    addShape(group.key + "_bos", group.title + "结构突破", "结构突破", group.color, group.shape, group.labelSize);
    addShape(group.key + "_choch", group.title + "结构转变", "结构转变", group.color, group.shape, group.labelSize);
  });

  [
    ["swing_hh", "更高高点", "更高高点", RED, "shape_label_down"],
    ["swing_lh", "更低高点", "更低高点", RED, "shape_label_down"],
    ["swing_hl", "更高低点", "更高低点", GREEN, "shape_label_up"],
    ["swing_ll", "更低低点", "更低低点", GREEN, "shape_label_up"],
  ].forEach(item => addShape(item[0], item[1], item[2], item[3], item[4], "small"));

  for (let slot = 0; slot < 2; slot += 1) {
    addLine("equal_high_" + slot, "等高点", RED, { linestyle: 2 });
    addLine("equal_low_" + slot, "等低点", GREEN, { linestyle: 2 });
  }
  addShape("equal_high_label", "等高点", "等高点", RED, "shape_label_down", "tiny");
  addShape("equal_low_label", "等低点", "等低点", GREEN, "shape_label_up", "tiny");

  addLine("trailing_top", "强势/弱势高点", RED, { plottype: 9, showLast: 20 });
  addLine("trailing_bottom", "强势/弱势低点", GREEN, { plottype: 9, showLast: 20 });
  addShape("strong_high", "强势高点", "强势高点", RED, "shape_label_down", "tiny", 1);
  addShape("weak_high", "弱势高点", "弱势高点", RED, "shape_label_down", "tiny", 1);
  addShape("strong_low", "强势低点", "强势低点", GREEN, "shape_label_up", "tiny", 1);
  addShape("weak_low", "弱势低点", "弱势低点", GREEN, "shape_label_up", "tiny", 1);

  [
    ["daily", "前日", BLUE, 0],
    ["weekly", "前周", BLUE, 1],
    ["monthly", "前月", BLUE, 2],
  ].forEach(item => {
    addLine(item[0] + "_high", item[1] + "高", item[2], { plottype: 9, linestyle: item[3], showLast: 20 });
    addLine(item[0] + "_low", item[1] + "低", item[2], { plottype: 9, linestyle: item[3], showLast: 20 });
  });

  [
    ["premium", "溢价区", RED],
    ["equilibrium", "均衡区", GRAY],
    ["discount", "折价区", GREEN],
  ].forEach(item => {
    addLine(item[0] + "_top", item[1] + "上沿", item[2], { visible: false, isHidden: true, transparency: 100, showLast: 20 });
    addLine(item[0] + "_bottom", item[1] + "下沿", item[2], { visible: false, isHidden: true, transparency: 100, showLast: 20 });
    addFill(item[0] + "_fill", item[1], item[0] + "_top", item[0] + "_bottom", item[2], 80);
  });

  ["internal", "swing"].forEach(kind => {
    for (let slot = 0; slot < MAX_ORDER_BLOCKS; slot += 1) {
      const prefix = kind + "_ob_" + slot;
      const internal = kind === "internal";
      addShape(prefix + "_bull", (internal ? "内部" : "摆动") + "看涨订单块 " + (slot + 1), "OB", internal ? "#3179F5" : "#1848CC", "shape_label_up", "tiny");
      addShape(prefix + "_bear", (internal ? "内部" : "摆动") + "看跌订单块 " + (slot + 1), "OB", internal ? "#F77C80" : "#B22833", "shape_label_down", "tiny");
    }
  });

  for (let slot = 0; slot < MAX_FAIR_VALUE_GAPS; slot += 1) {
    const prefix = "fvg_" + slot;
    ["bull", "bear"].forEach(bias => {
      addLine(prefix + "_" + bias + "_top", "FVG 上沿 " + slot, GREEN, { visible: false, isHidden: true, transparency: 100, showLast: 20 });
      addLine(prefix + "_" + bias + "_bottom", "FVG 下沿 " + slot, GREEN, { visible: false, isHidden: true, transparency: 100, showLast: 20 });
    });
    addFill(prefix + "_bull", "看涨 FVG " + (slot + 1), prefix + "_bull_top", prefix + "_bull_bottom", "#00FF68", 70);
    addFill(prefix + "_bear", "看跌 FVG " + (slot + 1), prefix + "_bear_top", prefix + "_bear_bottom", "#FF0008", 70);
  }

  addPlot("trend_bar_color", "bar_colorer", "K线趋势着色", null, { isHidden: true });

  const inputs = [
    { id: "show_internals", name: "显示内部结构", type: "bool", defval: true, group: "实时内部结构" },
    { id: "internal_bull", name: "看涨结构", type: "text", defval: ALL, options: [ALL, BOS, CHOCH], group: "实时内部结构" },
    { id: "internal_bear", name: "看跌结构", type: "text", defval: ALL, options: [ALL, BOS, CHOCH], group: "实时内部结构" },
    { id: "internal_filter", name: "共振过滤", type: "bool", defval: false, group: "实时内部结构" },
    { id: "show_structure", name: "显示摆动结构", type: "bool", defval: true, group: "实时摆动结构" },
    { id: "swing_bull", name: "看涨结构", type: "text", defval: ALL, options: [ALL, BOS, CHOCH], group: "实时摆动结构" },
    { id: "swing_bear", name: "看跌结构", type: "text", defval: ALL, options: [ALL, BOS, CHOCH], group: "实时摆动结构" },
    { id: "show_swings", name: "显示摆动点", type: "bool", defval: false, group: "实时摆动结构" },
    { id: "swings_length", name: "摆动长度", type: "integer", defval: 50, min: 10, max: 500, group: "实时摆动结构" },
    { id: "show_high_low", name: "显示强势/弱势高低点", type: "bool", defval: true, group: "实时摆动结构" },
    { id: "show_internal_ob", name: "内部订单块", type: "bool", defval: true, group: "订单块" },
    { id: "internal_ob_size", name: "内部订单块数量", type: "integer", defval: 5, min: 1, max: MAX_ORDER_BLOCKS, group: "订单块" },
    { id: "show_swing_ob", name: "摆动订单块", type: "bool", defval: false, group: "订单块" },
    { id: "swing_ob_size", name: "摆动订单块数量", type: "integer", defval: 5, min: 1, max: MAX_ORDER_BLOCKS, group: "订单块" },
    { id: "ob_filter", name: "订单块过滤", type: "text", defval: "ATR", options: ["ATR", "累计平均波幅"], group: "订单块" },
    { id: "ob_mitigation", name: "订单块失效判定", type: "text", defval: "高/低", options: ["收盘价", "高/低"], group: "订单块" },
    { id: "show_equal", name: "等高点/等低点", type: "bool", defval: true, group: "等高点/等低点" },
    { id: "equal_length", name: "确认K线数", type: "integer", defval: 3, min: 1, max: 100, group: "等高点/等低点" },
    { id: "equal_threshold", name: "阈值", type: "float", defval: 0.1, min: 0, max: 0.5, step: 0.1, group: "等高点/等低点" },
    { id: "show_fvg", name: "公允价值缺口", type: "bool", defval: false, group: "公允价值缺口" },
    { id: "fvg_auto_threshold", name: "自动阈值", type: "bool", defval: true, group: "公允价值缺口" },
    { id: "fvg_extend", name: "缺口延伸", type: "integer", defval: 1, min: 0, max: 100, group: "公允价值缺口" },
    { id: "show_daily", name: "日线前高前低", type: "bool", defval: false, group: "前高前低（多周期）" },
    { id: "show_weekly", name: "周线前高前低", type: "bool", defval: false, group: "前高前低（多周期）" },
    { id: "show_monthly", name: "月线前高前低", type: "bool", defval: false, group: "前高前低（多周期）" },
    { id: "show_zones", name: "溢价/折价区", type: "bool", defval: false, group: "溢价/折价区" },
    { id: "show_trend", name: "K线着色", type: "bool", defval: false, group: "聪明钱概念" },
  ];

  const defaultInputs = {};
  inputs.forEach(input => { defaultInputs[input.id] = input.defval; });

  const palettes = {
    trend_palette: {
      colors: {
        0: { name: "看涨" },
        1: { name: "看跌" },
      },
    },
  };
  plots[plotIndex.trend_bar_color].palette = "trend_palette";

  function createPivot() {
    return {
      currentLevel: NaN,
      lastLevel: NaN,
      previousLevel: NaN,
      crossed: false,
      barIndex: -1,
    };
  }

  function finite(value) {
    return Number.isFinite(value);
  }

  function allows(filter, tag) {
    return filter === ALL || (filter === BOS && tag === BOS) || (filter === CHOCH && tag === CHOCH);
  }

  function offsetValue(value, offset) {
    return { value, offset };
  }

  function periodKey(kind, time) {
    const date = new Date(time);
    if (kind === "daily") {
      return date.getUTCFullYear() + "-" + date.getUTCMonth() + "-" + date.getUTCDate();
    }
    if (kind === "monthly") {
      return date.getUTCFullYear() + "-" + date.getUTCMonth();
    }
    const monday = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
    const day = monday.getUTCDay() || 7;
    monday.setUTCDate(monday.getUTCDate() - day + 1);
    return monday.getUTCFullYear() + "-" + monday.getUTCMonth() + "-" + monday.getUTCDate();
  }

  function resolutionSeconds(context, PineJS) {
    const period = String(PineJS.Std.period(context) || (context.symbol && context.symbol.period) || "1D");
    const match = period.match(/^(\d*)([SDWM]?)$/);
    if (!match) return 60;
    const count = Number(match[1] || 1);
    const unit = match[2];
    if (unit === "S") return count;
    if (unit === "D") return count * 86400;
    if (unit === "W") return count * 604800;
    if (unit === "M") return count * 2592000;
    return count * 60;
  }

  return {
    idx: function (PineJS) {
      return {
        name: "Smart Money Concepts LuxAlgo",
        metainfo: {
          _metainfoVersion: 53,
          id: "CustomIndicatorsSmartMoneyLuxAlgo@tv-basicstudies-1",
          description: "聪明钱概念 SMC [LuxAlgo]",
          shortDescription: "聪明钱 SMC",
          is_price_study: true,
          linkedToSeries: true,
          isCustomIndicator: true,
          plots,
          palettes,
          filledAreas,
          defaults: {
            palettes: {
              trend_palette: {
                colors: {
                  0: { color: GREEN },
                  1: { color: RED },
                },
              },
            },
            styles: defaultStyles,
            filledAreasStyle,
            inputs: defaultInputs,
          },
          styles,
          inputs,
          format: { type: "inherit" },
        },
        constructor: function () {
          this.init = function () {
            this._bars = [];
            this._atr = NaN;
            this._trueRangeSum = 0;
            this._fvgDeltaSum = 0;
            this._lastTime = null;
            this._lastOutput = null;
            this._pendingSegments = [];
            this._segmentCounters = {};
            this._legs = {
              swing: { value: 0, previous: 0 },
              internal: { value: 0, previous: 0 },
              equal: { value: 0, previous: 0 },
            };
            this._swingHigh = createPivot();
            this._swingLow = createPivot();
            this._internalHigh = createPivot();
            this._internalLow = createPivot();
            this._equalHigh = createPivot();
            this._equalLow = createPivot();
            this._swingTrend = { bias: 0 };
            this._internalTrend = { bias: 0 };
            this._trailing = {
              top: NaN,
              bottom: NaN,
              barIndex: -1,
              lastTopIndex: -1,
              lastBottomIndex: -1,
            };
            this._orderBlocks = { internal: [], swing: [] };
            this._fvgSlots = Array.from({ length: MAX_FAIR_VALUE_GAPS }, () => ({ gap: null, initialized: false, freeAt: -1 }));
            this._periods = {};
            ["daily", "weekly", "monthly"].forEach(kind => {
              this._periods[kind] = {
                key: null,
                currentHigh: NaN,
                currentLow: NaN,
                previousHigh: NaN,
                previousLow: NaN,
                hasPrevious: false,
              };
            });
          };

          this._drawSegment = function (output, key, startLevel, endLevel, startIndex, endIndex, currentIndex) {
            const counter = this._segmentCounters[key] || 0;
            this._segmentCounters[key] = counter + 1;
            const slot = counter % 2;
            const id = key + "_" + slot;
            output[plotIndex[id]] = offsetValue(startLevel, startIndex - currentIndex);
            this._pendingSegments.push({ id, level: endLevel, endIndex });
          };

          this._drawStructure = function (output, group, pivot, tag, currentIndex) {
            this._drawSegment(output, group.key + "_structure", pivot.currentLevel, pivot.currentLevel, pivot.barIndex, currentIndex, currentIndex);
            const labelId = group.key + (tag === BOS ? "_bos" : "_choch");
            const middle = Math.round((pivot.barIndex + currentIndex) / 2);
            output[plotIndex[labelId]] = offsetValue(pivot.currentLevel, middle - currentIndex);
          };

          this._storeOrderBlock = function (kind, pivot, bias, currentIndex) {
            if (pivot.barIndex < 0 || currentIndex - pivot.barIndex < 1) return;
            let selected = null;
            for (let index = pivot.barIndex; index < currentIndex; index += 1) {
              const bar = this._bars[index];
              if (!selected) {
                selected = { index, high: bar.parsedHigh, low: bar.parsedLow };
              } else if (bias === BEARISH && bar.parsedHigh > selected.high) {
                selected = { index, high: bar.parsedHigh, low: bar.parsedLow };
              } else if (bias === BULLISH && bar.parsedLow < selected.low) {
                selected = { index, high: bar.parsedHigh, low: bar.parsedLow };
              }
            }
            if (!selected) return;
            const blocks = this._orderBlocks[kind];
            blocks.unshift({
              high: selected.high,
              low: selected.low,
              barIndex: selected.index,
              bias,
            });
            if (blocks.length > 100) blocks.pop();
          };

          this._displayStructure = function (output, internal, input, currentIndex) {
            const highPivot = internal ? this._internalHigh : this._swingHigh;
            const lowPivot = internal ? this._internalLow : this._swingLow;
            const trend = internal ? this._internalTrend : this._swingTrend;
            const previousBar = this._bars[currentIndex - 1];
            if (!previousBar) return;
            let bullishBar = true;
            let bearishBar = true;
            if (internal && input.internal_filter) {
              const bar = this._bars[currentIndex];
              bullishBar = bar.high - Math.max(bar.close, bar.open) > Math.min(bar.close, bar.open - bar.low);
              bearishBar = bar.high - Math.max(bar.close, bar.open) < Math.min(bar.close, bar.open - bar.low);
            }
            const internalHighDistinct = finite(highPivot.currentLevel) && finite(this._swingHigh.currentLevel) && highPivot.currentLevel !== this._swingHigh.currentLevel;
            const bullishExtra = internal ? internalHighDistinct && bullishBar : true;
            if (previousBar.close <= highPivot.previousLevel && this._bars[currentIndex].close > highPivot.currentLevel && !highPivot.crossed && bullishExtra) {
              const tag = trend.bias === BEARISH ? CHOCH : BOS;
              highPivot.crossed = true;
              trend.bias = BULLISH;
              const group = internal ? structureGroups[0] : structureGroups[2];
              const visible = internal ? input.show_internals && allows(input.internal_bull, tag) : input.show_structure && allows(input.swing_bull, tag);
              if (visible) this._drawStructure(output, group, highPivot, tag, currentIndex);
              if (internal ? input.show_internal_ob : input.show_swing_ob) {
                this._storeOrderBlock(internal ? "internal" : "swing", highPivot, BULLISH, currentIndex);
              }
            }
            const internalLowDistinct = finite(lowPivot.currentLevel) && finite(this._swingLow.currentLevel) && lowPivot.currentLevel !== this._swingLow.currentLevel;
            const bearishExtra = internal ? internalLowDistinct && bearishBar : true;
            if (previousBar.close >= lowPivot.previousLevel && this._bars[currentIndex].close < lowPivot.currentLevel && !lowPivot.crossed && bearishExtra) {
              const tag = trend.bias === BULLISH ? CHOCH : BOS;
              lowPivot.crossed = true;
              trend.bias = BEARISH;
              const group = internal ? structureGroups[1] : structureGroups[3];
              const visible = internal ? input.show_internals && allows(input.internal_bear, tag) : input.show_structure && allows(input.swing_bear, tag);
              if (visible) this._drawStructure(output, group, lowPivot, tag, currentIndex);
              if (internal ? input.show_internal_ob : input.show_swing_ob) {
                this._storeOrderBlock(internal ? "internal" : "swing", lowPivot, BEARISH, currentIndex);
              }
            }
          };

          this._updateStructure = function (output, kind, size, input, currentIndex) {
            if (currentIndex < size) return;
            const legState = this._legs[kind];
            const candidateIndex = currentIndex - size;
            const candidate = this._bars[candidateIndex];
            let highest = -Infinity;
            let lowest = Infinity;
            for (let index = Math.max(0, currentIndex - size + 1); index <= currentIndex; index += 1) {
              highest = Math.max(highest, this._bars[index].high);
              lowest = Math.min(lowest, this._bars[index].low);
            }
            legState.previous = legState.value;
            if (candidate.high > highest) {
              legState.value = BEARISH_LEG;
            } else if (candidate.low < lowest) {
              legState.value = BULLISH_LEG;
            }
            const change = legState.value - legState.previous;
            if (change === 0) return;
            const pivotLow = change === 1;
            const pivot = kind === "swing"
              ? (pivotLow ? this._swingLow : this._swingHigh)
              : kind === "internal"
                ? (pivotLow ? this._internalLow : this._internalHigh)
                : (pivotLow ? this._equalLow : this._equalHigh);
            const level = pivotLow ? candidate.low : candidate.high;
            if (kind === "equal" && finite(pivot.currentLevel) && finite(this._atr) && Math.abs(pivot.currentLevel - level) < input.equal_threshold * this._atr && pivot.barIndex >= 0) {
              const key = pivotLow ? "equal_low" : "equal_high";
              const previousLevel = pivot.currentLevel;
              this._drawSegment(output, key, previousLevel, level, pivot.barIndex, candidateIndex, currentIndex);
              const middle = Math.round((pivot.barIndex + candidateIndex) / 2);
              output[plotIndex[key + "_label"]] = offsetValue(level, middle - currentIndex);
            }
            pivot.lastLevel = pivot.currentLevel;
            pivot.currentLevel = level;
            pivot.crossed = false;
            pivot.barIndex = candidateIndex;
            if (kind === "swing") {
              if (pivotLow) {
                this._trailing.bottom = level;
                this._trailing.lastBottomIndex = candidateIndex;
              } else {
                this._trailing.top = level;
                this._trailing.lastTopIndex = candidateIndex;
              }
              this._trailing.barIndex = candidateIndex;
              if (input.show_swings) {
                let labelId;
                if (pivotLow) {
                  labelId = finite(pivot.lastLevel) && level >= pivot.lastLevel ? "swing_hl" : "swing_ll";
                } else {
                  labelId = finite(pivot.lastLevel) && level > pivot.lastLevel ? "swing_hh" : "swing_lh";
                }
                output[plotIndex[labelId]] = offsetValue(level, -size);
              }
            }
          };

          this._syncOrderBlocks = function (output, kind, visibleCount, input, currentIndex, isLastBar) {
            const bar = this._bars[currentIndex];
            const bearishSource = input.ob_mitigation === "收盘价" ? bar.close : bar.high;
            const bullishSource = input.ob_mitigation === "收盘价" ? bar.close : bar.low;
            this._orderBlocks[kind] = this._orderBlocks[kind].filter(block => {
              return !((block.bias === BEARISH && bearishSource > block.high) || (block.bias === BULLISH && bullishSource < block.low));
            });
            if (!isLastBar) return;
            const desired = this._orderBlocks[kind].slice(0, visibleCount);
            desired.forEach((block, index) => {
              const bias = block.bias === BULLISH ? "bull" : "bear";
              output[plotIndex[kind + "_ob_" + index + "_" + bias]] = (block.high + block.low) / 2;
            });
          };

          this._updateFairValueGaps = function (output, input, currentIndex) {
            const current = this._bars[currentIndex];
            this._fvgSlots.forEach(slot => {
              if (!slot.gap) return;
              const gap = slot.gap;
              const mitigated = (gap.bias === BULLISH && current.low < gap.bottom) || (gap.bias === BEARISH && current.high > gap.top);
              if (mitigated || currentIndex > gap.renderEnd) {
                slot.gap = null;
                slot.initialized = false;
                slot.freeAt = currentIndex;
              }
            });
            if (currentIndex >= 1) {
              const previous = this._bars[currentIndex - 1];
              const delta = (previous.close - previous.open) / (previous.open * 100);
              this._fvgDeltaSum += Math.abs(delta);
              const threshold = input.fvg_auto_threshold ? this._fvgDeltaSum / Math.max(1, currentIndex) * 2 : 0;
              if (currentIndex >= 2) {
                const twoBack = this._bars[currentIndex - 2];
                const bullish = current.low > twoBack.high && previous.close > twoBack.high && delta > threshold;
                const bearish = current.high < twoBack.low && previous.close < twoBack.low && -delta > threshold;
                if (bullish || bearish) {
                  const slot = this._fvgSlots.find(item => !item.gap && item.freeAt < currentIndex);
                  if (slot) {
                    const extend = Math.max(1, input.fvg_extend);
                    slot.gap = {
                      top: bullish ? current.low : twoBack.low,
                      bottom: bullish ? twoBack.high : current.high,
                      bias: bullish ? BULLISH : BEARISH,
                      sourceIndex: currentIndex - 1,
                      renderEnd: currentIndex + extend,
                    };
                    slot.initialized = false;
                  }
                }
              }
            }
            this._fvgSlots.forEach((slot, index) => {
              if (!slot.gap) return;
              const bias = slot.gap.bias === BULLISH ? "bull" : "bear";
              const topId = "fvg_" + index + "_" + bias + "_top";
              const bottomId = "fvg_" + index + "_" + bias + "_bottom";
              if (!slot.initialized) {
                output[plotIndex[topId]] = offsetValue(slot.gap.top, slot.gap.sourceIndex - currentIndex);
                output[plotIndex[bottomId]] = offsetValue(slot.gap.bottom, slot.gap.sourceIndex - currentIndex);
                slot.initialized = true;
              } else {
                output[plotIndex[topId]] = slot.gap.top;
                output[plotIndex[bottomId]] = slot.gap.bottom;
              }
            });
          };

          this._updatePeriod = function (output, kind, enabled, sameTimeframe, bar, currentIndex) {
            const state = this._periods[kind];
            const key = periodKey(kind, bar.time);
            if (state.key !== key) {
              if (state.key !== null) {
                state.previousHigh = state.currentHigh;
                state.previousLow = state.currentLow;
                state.hasPrevious = true;
              }
              state.key = key;
              state.currentHigh = bar.high;
              state.currentLow = bar.low;
            } else {
              state.currentHigh = Math.max(state.currentHigh, bar.high);
              state.currentLow = Math.min(state.currentLow, bar.low);
            }
            if (!enabled) return;
            const high = sameTimeframe ? state.currentHigh : state.previousHigh;
            const low = sameTimeframe ? state.currentLow : state.previousLow;
            if (!finite(high) || !finite(low) || (!sameTimeframe && !state.hasPrevious)) return;
            output[plotIndex[kind + "_high"]] = high;
            output[plotIndex[kind + "_low"]] = low;
          };

          this.main = function (context, inputCallback) {
            const time = PineJS.Std.time(context);
            if (this._lastTime === time && this._lastOutput) return this._lastOutput;
            const input = {};
            inputs.forEach((definition, index) => { input[definition.id] = inputCallback(index); });
            const output = new Array(plots.length).fill(NaN);
            const currentIndex = this._bars.length;
            const isLastBar = !!(context.symbol && context.symbol.isLastBar);
            const open = PineJS.Std.open(context);
            const high = PineJS.Std.high(context);
            const low = PineJS.Std.low(context);
            const close = PineJS.Std.close(context);
            const previous = this._bars[currentIndex - 1];
            const trueRange = previous
              ? Math.max(high - low, Math.abs(high - previous.close), Math.abs(low - previous.close))
              : high - low;
            this._trueRangeSum += trueRange;
            if (currentIndex === 199) {
              this._atr = this._trueRangeSum / 200;
            } else if (currentIndex >= 200) {
              this._atr = (this._atr * 199 + trueRange) / 200;
            }
            const volatility = input.ob_filter === "ATR"
              ? this._atr
              : currentIndex > 0 ? this._trueRangeSum / currentIndex : NaN;
            const highVolatility = finite(volatility) && high - low >= 2 * volatility;
            const bar = {
              open,
              high,
              low,
              close,
              time,
              trueRange,
              parsedHigh: highVolatility ? low : high,
              parsedLow: highVolatility ? high : low,
            };
            this._bars.push(bar);

            this._pendingSegments.forEach(segment => {
              output[plotIndex[segment.id]] = offsetValue(segment.level, segment.endIndex - currentIndex);
            });
            this._pendingSegments = [];

            this._trailing.top = finite(this._trailing.top) ? Math.max(high, this._trailing.top) : high;
            this._trailing.bottom = finite(this._trailing.bottom) ? Math.min(low, this._trailing.bottom) : low;
            if (this._trailing.top === high) this._trailing.lastTopIndex = currentIndex;
            if (this._trailing.bottom === low) this._trailing.lastBottomIndex = currentIndex;

            this._updateStructure(output, "swing", Math.max(1, Math.round(input.swings_length)), input, currentIndex);
            this._updateStructure(output, "internal", 5, input, currentIndex);
            if (input.show_equal) {
              this._updateStructure(output, "equal", Math.max(1, Math.round(input.equal_length)), input, currentIndex);
            }
            if (input.show_internals || input.show_internal_ob || input.show_trend) {
              this._displayStructure(output, true, input, currentIndex);
            }
            if (input.show_structure || input.show_swing_ob || input.show_high_low) {
              this._displayStructure(output, false, input, currentIndex);
            }
            [this._swingHigh, this._swingLow, this._internalHigh, this._internalLow].forEach(pivot => {
              pivot.previousLevel = pivot.currentLevel;
            });

            if (input.show_high_low) {
              output[plotIndex.trailing_top] = this._trailing.top;
              output[plotIndex.trailing_bottom] = this._trailing.bottom;
              if (this._swingTrend.bias !== 0 && isLastBar) {
                const highId = this._swingTrend.bias === BEARISH ? "strong_high" : "weak_high";
                const lowId = this._swingTrend.bias === BULLISH ? "strong_low" : "weak_low";
                output[plotIndex[highId]] = this._trailing.top;
                output[plotIndex[lowId]] = this._trailing.bottom;
              }
            }

            if (input.show_zones && this._trailing.barIndex >= 0 && finite(this._trailing.top) && finite(this._trailing.bottom)) {
              const top = this._trailing.top;
              const bottom = this._trailing.bottom;
              output[plotIndex.premium_top] = top;
              output[plotIndex.premium_bottom] = 0.95 * top + 0.05 * bottom;
              output[plotIndex.equilibrium_top] = 0.525 * top + 0.475 * bottom;
              output[plotIndex.equilibrium_bottom] = 0.525 * bottom + 0.475 * top;
              output[plotIndex.discount_top] = 0.95 * bottom + 0.05 * top;
              output[plotIndex.discount_bottom] = bottom;
            }

            this._syncOrderBlocks(output, "internal", input.show_internal_ob ? input.internal_ob_size : 0, input, currentIndex, isLastBar);
            this._syncOrderBlocks(output, "swing", input.show_swing_ob ? input.swing_ob_size : 0, input, currentIndex, isLastBar);
            if (input.show_fvg) this._updateFairValueGaps(output, input, currentIndex);

            const chartSeconds = resolutionSeconds(context, PineJS);
            this._updatePeriod(output, "daily", input.show_daily && chartSeconds <= 86400, chartSeconds === 86400, bar, currentIndex);
            this._updatePeriod(output, "weekly", input.show_weekly && chartSeconds <= 604800, chartSeconds === 604800, bar, currentIndex);
            this._updatePeriod(output, "monthly", input.show_monthly && chartSeconds <= 2592000, chartSeconds === 2592000, bar, currentIndex);

            if (input.show_trend && this._internalTrend.bias !== 0) {
              output[plotIndex.trend_bar_color] = this._internalTrend.bias === BULLISH ? 0 : 1;
            }
            this._lastTime = time;
            this._lastOutput = output;
            return output;
          };
        },
      };
    },
  };
})();
