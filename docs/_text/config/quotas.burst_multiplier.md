`quotas.burst_multiplier` scales the token-bucket burst above the publish rate as `ceil(rate * burst_multiplier)` when no explicit burst override is set. The default is 2.0. The range is 1.0 to 10.0.
