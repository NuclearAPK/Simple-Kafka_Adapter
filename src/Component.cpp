/*
 *  Modern Native AddIn
 *  Copyright (C) 2018  Infactum
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU Affero General Public License as
 *  published by the Free Software Foundation, either version 3 of the
 *  License, or (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU Affero General Public License for more details.
 *
 *  You should have received a copy of the GNU Affero General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>.
 *
 */

#include <algorithm>
#include <codecvt>
#include <cstdint>
#include <cwctype>
#include <locale>

#include "Component.h"

#define BASE_ERRNO     7

#ifdef _WIN32
#pragma warning (disable : 4267)
#endif

// utility wrapper to adapt locale-bound facets for wstring/wbuffer convert
template<class Facet>
struct deletable_facet : Facet
{
    template<class ...Args>
    deletable_facet(Args&& ...args) : Facet(std::forward<Args>(args)...) 
{}
    ~deletable_facet() {}
};

bool Component::Init(void *connection_) {
    connection = static_cast<IAddInDefBase *>(connection_);
    return connection != nullptr;
}

bool Component::setMemManager(void *memory_manager_) {
    memory_manager = static_cast<IMemoryManager *>(memory_manager_);
    return memory_manager != nullptr;
}

void Component::SetLocale(const WCHAR_T *locale) {
#ifdef CASE_INSENSITIVE
    try {
        std::locale::global(std::locale{toUTF8String(locale)});
    } catch (std::runtime_error &) {
        std::locale::global(std::locale{""});
    }
#endif
}

bool Component::RegisterExtensionAs(WCHAR_T **ext_name) {
    auto name = extensionName();

    try {
        storeVariable(name, ext_name);
    } catch (const std::bad_alloc &) {
        return false;
    }

    return true;
}

long Component::GetNProps() {
    return properties_meta.size();
}

long Component::FindProp(const WCHAR_T *prop_name) {

    std::wstring lookup_name = toWstring(prop_name);

#ifdef CASE_INSENSITIVE
    lookup_name = toUpper(lookup_name);

    for (auto i = 0u; i < properties_meta.size(); ++i) {
        if (toUpper(properties_meta[i].alias) == lookup_name
            || toUpper(properties_meta[i].alias_ru) == lookup_name) {
            return static_cast<long>(i);
        }
    }
#else
    for (auto i = 0u; i < properties_meta.size(); ++i) {
        if (properties_meta[i].alias == lookup_name
            || properties_meta[i].alias_ru == lookup_name) {
            return static_cast<long>(i);
        }
    }
#endif
    return -1;

}

const WCHAR_T *Component::GetPropName(long num, long lang_alias) {

    std::wstring *name;
    if (lang_alias == 0) {
        name = &(properties_meta[num].alias);
    } else {
        name = &(properties_meta[num].alias_ru);
    }

    WCHAR_T *result = nullptr;
    storeVariable(toUTF16String(*name), &result);

    return result;
}

bool Component::GetPropVal(const long num, tVariant *value) {

    try {
        auto tmp = properties_meta[num].getter();
        storeVariable(*tmp, *value);
    } catch (const std::exception &e) {
        AddError(ADDIN_E_FAIL, extensionName(), e.what(), 1005);
        return false;
    } catch (...) {
        AddError(ADDIN_E_FAIL, extensionName(), UNKNOWN_EXCP, 1006);
        return false;
    }

    return true;
}

bool Component::SetPropVal(const long num, tVariant *value) {

    try {
        auto tmp = toStlVariant(*value);
        properties_meta[num].setter(std::move(tmp));
    } catch (const std::exception &e) {
        AddError(ADDIN_E_FAIL, extensionName(), e.what(), 1007);
        return false;
    } catch (...) {
        AddError(ADDIN_E_FAIL, extensionName(), UNKNOWN_EXCP, 1008);
        return false;
    }

    return true;
}

bool Component::IsPropReadable(const long lPropNum) {
    return static_cast<bool>(properties_meta[lPropNum].getter);
}

bool Component::IsPropWritable(const long lPropNum) {
    return static_cast<bool>(properties_meta[lPropNum].setter);
}

long Component::GetNMethods() {
    return methods_meta.size();
}

long Component::FindMethod(const WCHAR_T *method_name) {

    std::wstring lookup_name = toWstring(method_name);

#ifdef CASE_INSENSITIVE
    lookup_name = toUpper(lookup_name);

    for (auto i = 0u; i < methods_meta.size(); ++i) {
        if (toUpper(methods_meta[i].alias) == lookup_name
            || toUpper(methods_meta[i].alias_ru) == lookup_name) {
            return static_cast<long>(i);
        }
    }
#else
    for (auto i = 0u; i < methods_meta.size(); ++i) {
        if (methods_meta[i].alias == lookup_name
            || methods_meta[i].alias_ru == lookup_name) {
            return static_cast<long>(i);
        }
    }
#endif

    return -1;
}

const WCHAR_T *Component::GetMethodName(const long num, const long lang_alias) {

    std::wstring *name;
    if (lang_alias == 0) {
        name = &(methods_meta[num].alias);
    } else {
        name = &(methods_meta[num].alias_ru);
    }

    WCHAR_T *result = nullptr;
    storeVariable(toUTF16String(*name), &result);

    return result;
}

long Component::GetNParams(const long method_num) {
    return methods_meta[method_num].params_count;
}

bool Component::GetParamDefValue(const long method_num, const long param_num, tVariant *def_value) {

    auto &def_args = methods_meta[method_num].default_args;

    auto it = def_args.find(param_num);
    if (it == def_args.end()) {
        return false;
    }

    storeVariable(it->second, *def_value);
    return true;
}

bool Component::HasRetVal(const long method_num) {
    return methods_meta[method_num].returns_value;
}

bool Component::CallAsProc(const long method_num, tVariant *params, const long array_size) {

    msg_err.clear();
    const std::wstring &alias = methods_meta[method_num].alias;
    bool ok = true;
    try {
        auto args = parseParams(params, array_size);
        onMethodBegin(alias, args);
        methods_meta[method_num].call(args);
#ifdef OUT_PARAMS
        storeParams(args, params);
#endif
    } catch (const std::exception &e) {
        msg_err = e.what();
        ok = false;
    } catch (...) {
        msg_err = UNKNOWN_EXCP;
        ok = false;
    }
    onMethodEnd(alias);

    return ok;
}

bool Component::CallAsFunc(const long method_num, tVariant *ret_value, tVariant *params, const long array_size) {

    // first must be GetLastError
    if (method_num != 0) {
        msg_err.clear();
    }
    variant_t result;
    bool ex = false;
    const std::wstring &alias = methods_meta[method_num].alias;
    try {
        auto args = parseParams(params, array_size);
        onMethodBegin(alias, args);
        result = methods_meta[method_num].call(args);
#ifdef OUT_PARAMS
        storeParams(args, params);
#endif
    } catch (const std::exception &e) {
        msg_err = e.what();
        ex = true;
    } catch (...) {
        msg_err = UNKNOWN_EXCP;
        ex = true;
    }
    // Error value of the method's own type (docs/exceptionHandling.md);
    // a variant_t method has no fixed type and stays undefined
    if (ex) {
        const auto &meta = methods_meta[method_num];
        if (meta.returns_bool) {
            result = false;
        } else if (meta.returns_int32_t) {
            result = -1;
        } else if (meta.returns_string) {
            result = std::string();
        } else if (meta.returns_double) {
            result = -1.0;
        }
    }
    onMethodEnd(alias);
    storeVariable(result, *ret_value);

    return true;
}

bool Component::AddError(unsigned short code, const std::string &src, const std::string &msg, long scode) {
    WCHAR_T *source = nullptr;
    WCHAR_T *descr = nullptr;

    storeVariable(src, &source);
    storeVariable(msg, &descr);

    bool success = connection->AddError(code, source, descr, RESULT_FROM_ERRNO(scode));

    memory_manager->FreeMemory(reinterpret_cast<void **>(&source));
    memory_manager->FreeMemory(reinterpret_cast<void **>(&descr));

    return success;
}

void Component::SetUserInterfaceLanguageCode(const WCHAR_T * lang)
{
    m_userLang.assign(lang);
}


bool Component::ExternalEvent(const std::string &src, const std::string &msg, const std::string &data) {
    WCHAR_T *wszSource = nullptr;
    WCHAR_T *wszMessage = nullptr;
    WCHAR_T *wszData = nullptr;

    storeVariable(src, &wszSource);
    storeVariable(msg, &wszMessage);
    storeVariable(data, &wszData);

    auto success = connection->ExternalEvent(wszSource, wszMessage, wszData);

    memory_manager->FreeMemory(reinterpret_cast<void **>(&wszSource));
    memory_manager->FreeMemory(reinterpret_cast<void **>(&wszMessage));
    memory_manager->FreeMemory(reinterpret_cast<void **>(&wszData));

    return success;
}

bool Component::ExternalEventFromThread(const std::string &src, const std::string &msg, const std::string &data) {
    std::u16string wSource = utf8ToUtf16Lenient(src);
    std::u16string wMessage = utf8ToUtf16Lenient(msg);
    std::u16string wData = utf8ToUtf16Lenient(data);

    std::lock_guard<std::mutex> lock(external_event_mutex);
    if (!connection) {
        return false;
    }
    return connection->ExternalEvent(reinterpret_cast<WCHAR_T *>(wSource.data()),
                                     reinterpret_cast<WCHAR_T *>(wMessage.data()),
                                     reinterpret_cast<WCHAR_T *>(wData.data()));
}

bool Component::SetEventBufferDepth(long depth) {
    return connection->SetEventBufferDepth(depth);
}

long Component::GetEventBufferDepth() {
    return connection->GetEventBufferDepth();
}

void Component::AddProperty(const std::wstring &alias, const std::wstring &alias_ru,
                            std::function<std::shared_ptr<variant_t>(void)> getter,
                            std::function<void(variant_t &&)> setter) {

    PropertyMeta meta{alias, alias_ru, std::move(getter), std::move(setter)};
    properties_meta.push_back(std::move(meta));
}

void Component::AddProperty(const std::wstring &alias, const std::wstring &alias_ru,
                            std::shared_ptr<variant_t> storage) {

    if (!storage) {
        return;
    }

    AddProperty(alias, alias_ru,
                [storage]() { // getter
                    return storage;
                },
                [storage](variant_t &&v) -> void { //setter
                    *storage = std::move(v);
                });

}

namespace {

// Narrows a 64-bit integer coming from the platform to the variant_t alternative
// that carries it without loss: int32_t while it fits, double otherwise.
variant_t fromWideInteger(int64_t value) {
    if (value >= INT32_MIN && value <= INT32_MAX)
        return static_cast<int32_t>(value);

    return static_cast<double>(value);
}

} // namespace

variant_t Component::toStlVariant(tVariant src) {
    switch (src.vt) {
        case VTYPE_EMPTY:
            return UNDEFINED;
        case VTYPE_I4: //int32_t
            return src.lVal;
        // Wide integer types are kept as int32_t while they fit, so that the
        // existing std::get<int32_t>() call sites keep working, and are widened
        // to double otherwise: variant_t has no int64_t alternative, and double
        // represents every integer exactly below 2^53 - far above any Kafka
        // offset or millisecond timestamp.
        case VTYPE_I8: //int64_t
            return fromWideInteger(src.llVal);
        case VTYPE_UI8: //uint64_t
            if (src.ullVal > static_cast<uint64_t>(INT64_MAX))
                return static_cast<double>(src.ullVal);
            return fromWideInteger(static_cast<int64_t>(src.ullVal));
        case VTYPE_UI4: //uint32_t
            return fromWideInteger(static_cast<int64_t>(src.ulVal));
        case VTYPE_INT: //int, depends on architecture
            return fromWideInteger(static_cast<int64_t>(src.intVal));
        case VTYPE_UINT: //unsigned int, depends on architecture
            return fromWideInteger(static_cast<int64_t>(src.uintVal));
        case VTYPE_I2: //int16_t
            return static_cast<int32_t>(src.shortVal);
        case VTYPE_UI2: //uint16_t
            return static_cast<int32_t>(src.ushortVal);
        case VTYPE_I1: //int8_t
            return static_cast<int32_t>(src.i8Val);
        case VTYPE_UI1: //uint8_t
            return static_cast<int32_t>(src.ui8Val);
        case VTYPE_R4: //float
            return static_cast<double>(src.fltVal);
        case VTYPE_R8: //double
            return src.dblVal;
        case VTYPE_PWSTR: { //std::string
            return toUTF8String(std::basic_string_view(src.pwstrVal, src.wstrLen));
        }
        case VTYPE_BOOL:
            return src.bVal;
        case VTYPE_BLOB:
            return std::vector<char>(src.pstrVal, src.pstrVal + src.strLen);
        case VTYPE_TM:
            return src.tmVal;
        default:
            throw std::bad_cast();
    }
}

void Component::storeVariable(const variant_t &src, tVariant &dst) {

    if (dst.vt == VTYPE_PWSTR && dst.pwstrVal != nullptr) {
        memory_manager->FreeMemory(reinterpret_cast<void **>(&dst.pwstrVal));
    }

    if ((dst.vt == VTYPE_PSTR || dst.vt == VTYPE_BLOB) && dst.pstrVal != nullptr) {
        memory_manager->FreeMemory(reinterpret_cast<void **>(&dst.pstrVal));
    }

    std::visit(overloaded{
            [&](std::monostate) { dst.vt = VTYPE_EMPTY; },
            [&](const int32_t &v) {
                dst.vt = VTYPE_I4;
                dst.lVal = v;
            },        
            [&](const double &v) {
                dst.vt = VTYPE_R8;
                dst.dblVal = v;
            },
            [&](const bool v) {
                dst.vt = VTYPE_BOOL;
                dst.bVal = v;
            },
            [&](const std::tm &v) {
                dst.vt = VTYPE_TM;
                dst.tmVal = v;
            },
            [&](const std::string &v) { storeVariable(v, dst); },
            [&](const std::vector<char> &v) { storeVariable(v, dst); }

    }, src);

}

void Component::storeVariable(const std::string &src, tVariant &dst) {

    std::u16string tmp = toUTF16String(src);

    dst.vt = VTYPE_PWSTR;
    storeVariable(tmp, &dst.pwstrVal);
    dst.wstrLen = static_cast<uint32_t>(tmp.length());
}

void Component::storeVariable(const std::string &src, WCHAR_T **dst) {
    std::u16string tmp = toUTF16String(src);
    storeVariable(tmp, dst);
}

void Component::storeVariable(const std::u16string &src, WCHAR_T **dst) {

    size_t c_size = (src.size() + 1) * sizeof(char16_t);

    if (!memory_manager || !memory_manager->AllocMemory(reinterpret_cast<void **>(dst), c_size)) {
        throw std::bad_alloc();
    };

    memcpy(*dst, src.c_str(), c_size);
}

void Component::storeVariable(const std::vector<char> &src, tVariant &dst) {

    dst.vt = VTYPE_BLOB;
    dst.strLen = src.size();

    if (!memory_manager || !memory_manager->AllocMemory(reinterpret_cast<void **>(&dst.pstrVal), src.size())) {
        throw std::bad_alloc();
    };

    memcpy(dst.pstrVal, src.data(), src.size());
}

std::vector<variant_t> Component::parseParams(tVariant *params, long array_size) {
    std::vector<variant_t> result;

    auto size = static_cast<const unsigned long>(array_size);
    result.reserve(size);
    for (size_t i = 0; i < size; i++) {
        result.emplace_back(toStlVariant(params[i]));
    }

    return result;
}

void Component::storeParams(const std::vector<variant_t> &src, tVariant *dest) {
    for (size_t i = 0; i < src.size(); i++) {
        storeVariable(src[i], dest[i]);
    }
}

std::wstring Component::toUpper(std::wstring str) {
    std::transform(str.begin(), str.end(), str.begin(), std::towupper);
    return str;
}

std::string Component::toUTF8String(std::basic_string_view<WCHAR_T> src) {
#if (defined _WIN32 && _MSC_VER < 1930)
    static std::wstring_convert<std::codecvt_utf8_utf16<wchar_t>> cvt_utf8_utf16;
    return cvt_utf8_utf16.to_bytes(src.data(), src.data() + src.size());
#else 
    static std::wstring_convert<deletable_facet<std::codecvt<char16_t, char, std::mbstate_t>>, char16_t> conv16;
    // Convert by explicit range: the 1C buffer is (pwstrVal, wstrLen) and is not
    // guaranteed to be null-terminated. The pointer-only to_bytes() overload reads
    // until a NUL via char_traits::length(), which over-reads past the buffer for
    // large, non-terminated strings and can hit an unmapped page (access violation).
    return conv16.to_bytes(src.data(), src.data() + src.size());
#endif
}

std::wstring Component::toWstring(std::basic_string_view<WCHAR_T> src) {
#if (defined _WIN32 && _MSC_VER < 1930)
    return std::wstring(src);
#else
    static std::wstring_convert<std::codecvt_utf16<wchar_t, 0x10ffff, std::little_endian>> conv;
    return conv.from_bytes(reinterpret_cast<const char*>(src.data()),
                           reinterpret_cast<const char*>(src.data() + src.size()));
#endif
}

std::u16string Component::toUTF16String(std::string_view src) {
#if (defined _WIN32 && _MSC_VER < 1930)
    static std::wstring_convert<std::codecvt_utf8_utf16<wchar_t>> cvt_utf8_utf16;
    std::wstring tmp = cvt_utf8_utf16.from_bytes(src.data(), src.data() + src.size());
    return std::u16string(reinterpret_cast<const char16_t *>(tmp.data()), tmp.size());
#else 
    static std::wstring_convert<deletable_facet<std::codecvt<char16_t, char, std::mbstate_t>>, char16_t> conv16;
    // Convert by explicit range (see toUTF8String): the pointer-only from_bytes()
    // overload ignores src.size() and stops at the first NUL, which truncates
    // strings with embedded NULs and over-reads non-terminated string_views.
    return conv16.from_bytes(src.data(), src.data() + src.size());
#endif
}

std::u16string Component::utf8ToUtf16Lenient(std::string_view src) {
    static_assert(sizeof(WCHAR_T) == sizeof(char16_t), "WCHAR_T must be 2 bytes");

    constexpr char16_t replacement = 0xFFFD;
    std::u16string result;
    result.reserve(src.size());

    const auto *p = reinterpret_cast<const unsigned char *>(src.data());
    const size_t n = src.size();
    size_t i = 0;
    while (i < n) {
        const unsigned char c = p[i];
        uint32_t cp = 0;
        size_t len = 0;
        uint32_t min_cp = 0;
        if (c < 0x80) {
            cp = c; len = 1;
        } else if ((c & 0xE0) == 0xC0) {
            cp = c & 0x1F; len = 2; min_cp = 0x80;
        } else if ((c & 0xF0) == 0xE0) {
            cp = c & 0x0F; len = 3; min_cp = 0x800;
        } else if ((c & 0xF8) == 0xF0) {
            cp = c & 0x07; len = 4; min_cp = 0x10000;
        } else {
            result.push_back(replacement);
            ++i;
            continue;
        }

        if (i + len > n) {
            result.push_back(replacement);
            ++i;
            continue;
        }

        bool valid = true;
        for (size_t k = 1; k < len; ++k) {
            const unsigned char cc = p[i + k];
            if ((cc & 0xC0) != 0x80) {
                valid = false;
                break;
            }
            cp = (cp << 6) | (cc & 0x3F);
        }
        if (!valid || cp < min_cp || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) {
            result.push_back(replacement);
            ++i;
            continue;
        }

        if (cp >= 0x10000) {
            cp -= 0x10000;
            result.push_back(static_cast<char16_t>(0xD800 + (cp >> 10)));
            result.push_back(static_cast<char16_t>(0xDC00 + (cp & 0x3FF)));
        } else {
            result.push_back(static_cast<char16_t>(cp));
        }
        i += len;
    }
    return result;
}

std::u16string Component::toUTF16String(std::wstring_view src) {
#if (defined _WIN32 && _MSC_VER < 1930)
    return std::u16string(reinterpret_cast<const char16_t *>(src.data()), src.size());
#else
    static std::wstring_convert<std::codecvt_utf8<wchar_t>> conv_wide_to_utf8;
    return toUTF16String(conv_wide_to_utf8.to_bytes(src.data(), src.data() + src.size()));
#endif
}
