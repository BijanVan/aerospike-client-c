###############################################################################
##  COMMON MODULE                                                            ##
###############################################################################

ifndef COMMON
  $(warning ***************************************************************)
  $(warning *)
  $(warning *  COMMON is not defined. )
  $(warning *  COMMON should be set to a valid path. )
  $(warning *)
  $(warning ***************************************************************)
  $(error )
endif

ifeq ($(wildcard $(COMMON)/Makefile),)
  $(warning ***************************************************************)
  $(warning *)
  $(warning *  COMMON is '$(COMMON)')
  $(warning *  COMMON doesn't contain 'Makefile'. )
  $(warning *  COMMON should be set to a valid path. )
  $(warning *)
  $(warning ***************************************************************)
  $(error )
endif

COMMON-TARGET := $(subst $(COMMON)/$(SOURCE_INCL),$(TARGET_INCL),$(COMMON-HEADERS))

.PHONY: COMMON-build
COMMON-build: $(COMMON)/$(TARGET_LIB)/libaerospike-common.a

.PHONY: COMMON-clean
COMMON-clean:
	$(MAKE) -e -C $(COMMON) clean

$(COMMON)/$(TARGET_LIB)/libaerospike-common.a:
	$(MAKE) -e -C $(COMMON) libaerospike-common.a

.PHONY: COMMON-prepare
COMMON-prepare: $(COMMON-TARGET)
	$(MAKE) -e -C $(COMMON) prepare

$(TARGET_INCL)/%.h: $(COMMON)/$(SOURCE_INCL)/%.h
	@mkdir -p $(@D)
	cp $< $@

###############################################################################
##  MOD-LUA MODULE                                                           ##
###############################################################################

ifndef MOD_LUA
  $(warning ***************************************************************)
  $(warning *)
  $(warning *  MOD_LUA is not defined. )
  $(warning *  MOD_LUA should be set to a valid path. )
  $(warning *)
  $(warning ***************************************************************)
  $(error )
endif

ifeq ($(wildcard $(MOD_LUA)/Makefile),)
  $(warning ***************************************************************)
  $(warning *)
  $(warning *  MOD_LUA is '$(MOD_LUA)')
  $(warning *  MOD_LUA doesn't contain 'Makefile'. )
  $(warning *  MOD_LUA should be set to a valid path. )
  $(warning *)
  $(warning ***************************************************************)
  $(error )
endif

.PHONY: MOD_LUA-build
MOD_LUA-build: $(MOD_LUA)/$(TARGET_LIB)/libmod_lua.a

.PHONY: MOD_LUA-clean
MOD_LUA-clean:
	$(MAKE) -e -C $(MOD_LUA) clean COMMON=$(COMMON) LUAMOD=$(LUAMOD)

$(MOD_LUA)/$(TARGET_LIB)/libmod_lua.a: $(COMMON)/$(TARGET_LIB)/libaerospike-common.a
	$(MAKE) -e -C $(MOD_LUA) COMMON=$(COMMON) LUAMOD=$(LUAMOD) EXT_CFLAGS=-DAS_MOD_LUA_CLIENT

.PHONY: MOD_LUA-prepare
	$(MAKE) -e -C $(MOD_LUA) prepare COMMON=$(COMMON) LUAMOD=$(LUAMOD)

###############################################################################
##  MOD-WASM MODULE                                                          ##
###############################################################################

ifeq ($(USE_WASM),1)

PIXI ?= $(shell command -v pixi 2>/dev/null || echo $(HOME)/.pixi/bin/pixi)

.PHONY: MOD_WASM-build
MOD_WASM-build:
	$(PIXI) run --manifest-path $(MOD_WASM)/pixi.toml build
	@mkdir -p $(MOD_WASM_STAGE_LIB) $(MOD_WASM_OBJ_DIR) $(dir $(MOD_WASM_STAMP))
	@cp -L $(MOD_WASM_ENV_LIB)/libwasmtime.so $(MOD_WASM_STAGE_LIB)/libwasmtime.so.tmp && mv -f $(MOD_WASM_STAGE_LIB)/libwasmtime.so.tmp $(MOD_WASM_STAGE_LIB)/libwasmtime.so
	@cp -L $(MOD_WASM_ENV_LIB)/libstdc++.so.6 $(MOD_WASM_STAGE_LIB)/libstdc++.so.6.tmp && mv -f $(MOD_WASM_STAGE_LIB)/libstdc++.so.6.tmp $(MOD_WASM_STAGE_LIB)/libstdc++.so.6
	@ln -sfn libstdc++.so.6 $(MOD_WASM_STAGE_LIB)/libstdc++.so
	@cp -L $(MOD_WASM_ENV_LIB)/libgcc_s.so.1 $(MOD_WASM_STAGE_LIB)/libgcc_s.so.1.tmp && mv -f $(MOD_WASM_STAGE_LIB)/libgcc_s.so.1.tmp $(MOD_WASM_STAGE_LIB)/libgcc_s.so.1
	@cp $(MOD_WASM_ENV_LIB)/libgcc_s.so $(MOD_WASM_STAGE_LIB)/libgcc_s.so.tmp && mv -f $(MOD_WASM_STAGE_LIB)/libgcc_s.so.tmp $(MOD_WASM_STAGE_LIB)/libgcc_s.so
	@new_sig="$$(sha256sum $(MOD_WASM_ARCHIVE) | awk '{print $$1}')"; \
	if [ ! -f $(MOD_WASM_STAMP) ] || [ "$$(cat $(MOD_WASM_STAMP))" != "$$new_sig" ] || [ -z "$$(ls -A $(MOD_WASM_OBJ_DIR) 2>/dev/null)" ]; then \
		rm -f $(MOD_WASM_OBJ_DIR)/*.o && \
		(cd $(MOD_WASM_OBJ_DIR) && $(AR) x $(MOD_WASM_ARCHIVE)) && \
		printf '%s\n' "$$new_sig" > $(MOD_WASM_STAMP); \
	fi

$(MOD_WASM_STAMP): MOD_WASM-build

.PHONY: MOD_WASM-prepare
MOD_WASM-prepare:

.PHONY: MOD_WASM-clean
MOD_WASM-clean:
	@rm -rf $(MOD_WASM_OBJ_DIR) $(MOD_WASM_STAGE_LIB) $(MOD_WASM_STAMP)

endif
