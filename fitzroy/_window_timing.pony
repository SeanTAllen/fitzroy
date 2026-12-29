class val _WindowTiming
  let width: U64
  let slide: U64
  let interval: U64
  let pane: U64
  let delay: U64
  let horizon: U64
  let slots: U64
  let _windows: U64

  new val create(width': U64, slide': U64, requested: U64) =>
    width = width'
    slide = slide'
    interval = (width + requested) * 2
    var a = width
    var b = slide
    while b != 0 do
      let remainder = a % b
      a = b
      b = remainder
    end
    pane = a
    delay = ((requested + (slide - 1)) / slide) * slide
    horizon = width + delay
    slots = horizon / pane
    _windows = (horizon + (slide - 1)) / slide

  // cutoff is the latest start that can close. During a flush this
  // avoids adding the horizon to a timestamp that can already be U64.max.
  fun closures(start: U64, cutoff: U64): (U64, U64) =>
    if start > cutoff then return (0, 0) end
    let distance = cutoff - start
    let count = ((distance / slide).min(_windows - 1)) + 1
    // Apply the gap only after the final slide expires all old panes.
    let last = horizon - pane
    (count, distance - distance.min(last))
