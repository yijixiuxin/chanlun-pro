var TvIdxChanlunAdaptiveEMA = (function () {
  const REGION_EVENT = "chanlun-adaptive-ema-region";
  const regions = {};
  const chartStates = new WeakMap();

  function publishRegion(key, region) {
    regions[key] = region;
    window.dispatchEvent(
      new CustomEvent(REGION_EVENT, { detail: { key: key, region: region } })
    );
  }

  function removeRegionRays(chart, state) {
    state.rayIds.forEach((id) => {
      Promise.resolve(id)
        .then((entityId) => chart.removeEntity(entityId))
        .catch(() => {});
    });
    state.rayIds = [];
  }

  function copyPending(pending) {
    return {
      resistance: { ...pending.resistance },
      support: { ...pending.support },
    };
  }

  return {
    regionEvent: REGION_EVENT,
    syncChart: function (chart, key, ownerStudyId) {
      let state = chartStates.get(chart);
      if (!state) {
        state = { signature: "", rayIds: [] };
        chartStates.set(chart, state);
      }

      const region = ownerStudyId ? regions[key] : null;
      const signature = JSON.stringify([key, region, ownerStudyId || ""]);
      if (state.signature === signature) return;

      removeRegionRays(chart, state);
      state.signature = signature;
      if (!region) return;

      const isResistance = region.type === "resistance";
      const color = isResistance ? "#F23645" : "#089981";
      const label = isResistance ? "压力" : "支撑";
      const levels = [
        { time: region.highTime, price: region.high, text: label + "上沿" },
        { time: region.lowTime, price: region.low, text: label + "下沿" },
      ];
      levels.forEach((level) => {
        const id = chart.createShape(
          { time: level.time, price: level.price },
          {
            shape: "horizontal_ray",
            text: level.text,
            lock: true,
            disableSelection: true,
            disableSave: true,
            disableUndo: true,
            showInObjectsTree: false,
            ownerStudyId: ownerStudyId,
            overrides: {
              linecolor: color,
              linestyle: 0,
              linewidth: 2,
              showPrice: true,
              textcolor: color,
              fontsize: 12,
            },
          }
        );
        state.rayIds.push(id);
      });
    },
    idx: function (PineJS) {
      return {
        name: "缠论自适应EMA",
        metainfo: {
          _metainfoVersion: 53,
          id: "CustomIndicatorsChanlunAdaptiveEMA@tv-basicstudies-1",
          description: "缠论自适应EMA",
          shortDescription: "缠论自适应EMA",
          is_price_study: true,
          isCustomIndicator: true,
          plots: [
            {
              id: "plot_ema_short",
              type: "line",
            },
            {
              id: "plot_ema_long",
              type: "line",
            },
            {
              id: "plot_ema_mid",
              type: "line",
            },
          ],
          defaults: {
            palettes: {},
            styles: {
              plot_ema_short: {
                linestyle: 0,
                linewidth: 3,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#FF9500",
              },
              plot_ema_long: {
                linestyle: 0,
                linewidth: 4,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#D500F9",
              },
              plot_ema_mid: {
                linestyle: 0,
                linewidth: 2,
                plottype: 0,
                trackPrice: false,
                transparency: 0,
                visible: true,
                color: "#00BFFF",
              },
            },
            inputs: {
              ema_short: 0,
              ema_long: 0,
              short_min: 15,
              short_max: 40,
              long_min: 30,
              long_max: 200,
              min_ratio: 1.5,
              show_cross_region: false,
            },
          },
          styles: {
            plot_ema_short: {
              title: "短EMA",
              histogramBase: 0,
            },
            plot_ema_long: {
              title: "长EMA",
              histogramBase: 0,
            },
            plot_ema_mid: {
              title: "中EMA",
              histogramBase: 0,
            },
          },
          inputs: [
            {
              id: "ema_short",
              name: "当前短周期(自动)",
              type: "integer",
              defval: 0,
              min: 0,
              max: 2000,
              group: "当前周期",
            },
            {
              id: "ema_long",
              name: "当前长周期(自动)",
              type: "integer",
              defval: 0,
              min: 0,
              max: 3000,
              group: "当前周期",
            },
            {
              id: "short_min",
              name: "短均线范围-最小",
              type: "integer",
              defval: 20,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "short_max",
              name: "短均线范围-最大",
              type: "integer",
              defval: 50,
              min: 2,
              max: 200,
              group: "短均线搜索范围",
            },
            {
              id: "long_min",
              name: "长均线范围-最小",
              type: "integer",
              defval: 50,
              min: 2,
              max: 500,
              group: "长均线搜索范围",
            },
            {
              id: "long_max",
              name: "长均线范围-最大",
              type: "integer",
              defval: 200,
              min: 2,
              max: 500,
              group: "长均线搜索范围",
            },
            {
              id: "min_ratio",
              name: "长短最小倍数",
              type: "float",
              defval: 2.0,
              min: 1.0,
              max: 10.0,
              step: 0.1,
              group: "约束",
            },
            {
              id: "show_cross_region",
              name: "显示压力/支撑区域",
              type: "bool",
              defval: false,
              group: "压力/支撑区域",
            },
          ],
          format: {},
        },
        constructor: function () {
          this._previous = null;
          this._pending = { resistance: {}, support: {} };
          this._lastRegion = null;
          this._lastBarState = null;

          this._updateCrossRegion = function (previous, current) {
            const pairs = [
              { id: "short_mid", a: "short", b: "mid" },
              { id: "short_long", a: "short", b: "long" },
              { id: "mid_long", a: "mid", b: "long" },
            ];

            pairs.forEach((pair) => {
              const previousDiff = previous[pair.a] - previous[pair.b];
              const currentDiff = current[pair.a] - current[pair.b];
              let type = null;
              if (previousDiff >= 0 && currentDiff < 0) {
                type = "resistance";
              } else if (previousDiff <= 0 && currentDiff > 0) {
                type = "support";
              }
              if (!type) return;

              const opposite = type === "resistance" ? "support" : "resistance";
              this._pending[opposite] = {};
              const ratio = previousDiff / (previousDiff - currentDiff);
              this._pending[type][pair.id] = {
                time: previous.time + ratio * (current.time - previous.time),
                price:
                  previous[pair.a] +
                  ratio * (current[pair.a] - previous[pair.a]),
              };

              const points = Object.values(this._pending[type]);
              if (points.length !== 3) return;
              const highPoint = points.reduce((high, point) =>
                point.price > high.price ? point : high
              );
              const lowPoint = points.reduce((low, point) =>
                point.price < low.price ? point : low
              );
              this._lastRegion = {
                type: type,
                high: highPoint.price,
                highTime: highPoint.time,
                low: lowPoint.price,
                lowTime: lowPoint.time,
              };
              this._pending.resistance = {};
              this._pending.support = {};
            });
          };

          this.main = function (context, inputCallback) {
            this._context = context;
            this._input = inputCallback;

            // 平台会把自适应 EMA 参数接口返回的参数写入该全局对象，
            // key 为 “标的ticker_周期”，例如 a:SH.000001_1D
            const ticker = PineJS.Std.ticker(context) || "";
            const period = context.symbol.period;
            const dataKey = ticker + "_" + period;
            const globalParams =
              (window.chanlun_adaptive_ema_params || {})[dataKey] || {};

            // 平台会把接口返回的周期回显到前两个输入；输入为 0 时使用全局参数兜底
            const shortPeriod =
              this._input(0) > 0 ? this._input(0) : globalParams.short || 30;
            const longPeriod =
              this._input(1) > 0 ? this._input(1) : globalParams.long || 100;
            const showCrossRegion = this._input(7);
            const time = PineJS.Std.time(context);
            const isLastBar = !!(context.symbol && context.symbol.isLastBar);

            const midPeriod = Math.round((shortPeriod + longPeriod) / 2);
            const c = context.new_var(PineJS.Std.close(context));
            const shortValue = PineJS.Std.ema(c, shortPeriod, context);
            const longValue = PineJS.Std.ema(c, longPeriod, context);
            const midValue = PineJS.Std.ema(c, midPeriod, context);
            const current = {
              time: time / 1000,
              short: shortValue,
              mid: midValue,
              long: longValue,
            };

            if (
              this._previous &&
              current.time === this._previous.time &&
              this._lastBarState
            ) {
              this._previous = this._lastBarState.previous;
              this._pending = copyPending(this._lastBarState.pending);
              this._lastRegion = this._lastBarState.lastRegion;
            } else {
              if (this._previous && current.time < this._previous.time) {
                this._previous = null;
                this._pending = { resistance: {}, support: {} };
                this._lastRegion = null;
              }
              this._lastBarState = {
                previous: this._previous,
                pending: copyPending(this._pending),
                lastRegion: this._lastRegion,
              };
            }
            if (
              this._previous &&
              [this._previous, current].every((values) =>
                [values.short, values.mid, values.long, values.time].every(
                  Number.isFinite
                )
              )
            ) {
              this._updateCrossRegion(this._previous, current);
            }

            this._previous = current;
            if (isLastBar) publishRegion(dataKey, showCrossRegion ? this._lastRegion : null);
            return [shortValue, longValue, midValue];
          };
        },
      };
    },
  };
})();
