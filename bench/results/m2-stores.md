**One hot key** (million requests/sec, median; ns/op min to max below)

| Store | 1 core | 2 cores | 4 cores | 8 cores | 10 cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| Global lock | **26.7**<br>37.3 to 38.0 ns | **7.2**<br>139.2 to 139.9 ns | **6.0**<br>167.3 to 169.8 ns | **6.8**<br>146.3 to 154.8 ns | **6.6**<br>149.7 to 152.4 ns |
| Sharded (64) | **24.7**<br>39.3 to 42.0 ns | **7.5**<br>132.6 to 135.0 ns | **6.1**<br>154.7 to 165.1 ns | **6.0**<br>161.2 to 169.2 ns | **6.0**<br>162.6 to 169.2 ns |
| sync.Map | **24.4**<br>40.2 to 43.7 ns | **9.9**<br>62.5 to 141.4 ns | **7.5**<br>99.3 to 175.8 ns | **7.5**<br>126.5 to 157.8 ns | **6.9**<br>140.2 to 179.3 ns |

**100,000 known keys** (million requests/sec, median; ns/op min to max below)

| Store | 1 core | 2 cores | 4 cores | 8 cores | 10 cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| Global lock | **16.6**<br>59.7 to 64.8 ns | **8.9**<br>93.8 to 125.7 ns | **6.7**<br>139.2 to 161.7 ns | **5.6**<br>174.4 to 183.0 ns | **5.0**<br>196.6 to 211.1 ns |
| Sharded (64) | **14.6**<br>68.0 to 72.8 ns | **23.0**<br>42.5 to 44.8 ns | **35.2**<br>27.3 to 32.1 ns | **36.9**<br>26.2 to 28.0 ns | **37.3**<br>26.5 to 27.8 ns |
| sync.Map | **9.9**<br>99.1 to 105.5 ns | **17.8**<br>53.1 to 57.6 ns | **28.0**<br>35.2 to 37.2 ns | **33.5**<br>29.2 to 32.3 ns | **32.6**<br>28.2 to 32.6 ns |

**A new key every request** (million requests/sec, median; ns/op min to max below)

| Store | 1 core | 2 cores | 4 cores | 8 cores | 10 cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| Global lock | **5.3**<br>184.4 to 205.1 ns | **4.2**<br>234.6 to 246.2 ns | **3.4**<br>281.6 to 298.9 ns | **2.8**<br>328.1 to 382.1 ns | **2.6**<br>375.8 to 396.5 ns |
| Sharded (64) | **4.8**<br>196.1 to 222.3 ns | **7.0**<br>140.7 to 151.5 ns | **9.4**<br>99.8 to 131.0 ns | **9.6**<br>102.8 to 107.9 ns | **9.4**<br>99.8 to 119.2 ns |
| sync.Map | **3.8**<br>259.9 to 386.0 ns | **6.6**<br>132.8 to 171.2 ns | **11.2**<br>77.2 to 93.9 ns | **16.7**<br>58.1 to 65.2 ns | **18.8**<br>48.7 to 75.8 ns |

