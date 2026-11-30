from typing import Any, Dict, List, Optional
import yaml
from datetime import datetime
from sqlalchemy import func, and_, or_
from sqlalchemy.orm import Session

from models.model import SegmentsLocationDetail, WorkerTask, LOC_ORG_HIERARCHY
from models.xconfiguration import XstoreConfigurationAttributes, XstoreConfigurationLocationSegments
from service.worker import create_worker_task
from utils.logger import app_logger
from utils.path_utils import get_config_dir
from utils.translator import get_message
from sqlalchemy import func, and_, or_, case

ATTR_POOL_FILE = "Xconfiguration.yaml"
TEMPLATE_FILE = "Xconfiguration_template.yaml"

# (filename, org_id) -> 解析后的 dict
_CACHE: Dict[Any, Dict[str, Any]] = {}


mapping_file = open('./config/mapping.yaml', 'r', encoding='utf-8')
mapping_config = yaml.safe_load(mapping_file)
xconfig_mapping = mapping_config.get("xconfig_mapping", {})

# attribute_value 里代表"开启"的序列化取值(与 _serialize_attr_value 的 "true"/"false" 对齐)
TRUE_VALUES = {"true", "1", "yes", "y", "on"}

XCONFIG_TABLE_KEY = ['organization_id', 'privilege_type']


def _get_org_id_by_location(session: Session, location_id) -> Optional[str]:
    """由门店 rtl_loc_id 反查所属 SALESORG(LOC_ORG_HIERARCHY.STORE.PARENT_VALUE)"""
    row = session.query(LOC_ORG_HIERARCHY.PARENT_VALUE).filter(
        LOC_ORG_HIERARCHY.ORG_CODE == 'STORE',
        LOC_ORG_HIERARCHY.ORG_VALUE == str(location_id).strip(),
    ).first()
    return row[0] if row and row[0] else None


async def process_configuration_data(data_key: str, session: Session, location_id: str) -> List[Dict[str, Any]]:
    """
    处理 xstore 配置下发数据(参照 process_segment_data)。

    data_key 为 configuration_class,location_id 为门店 rtl_loc_id:
    1. 由门店反查所属 org_id;
    2. 读取 (org_id, configuration_class) 下保存的属性值;
    3. 按 xconfig_mapping.SEC_PRIVILEGE 生成 sec_privilege 行:
       attribute_value 直接映射 group_membership("1" => "AAA=", "0" => "DwA="),
       每个属性生成一条记录,description = description_prefix + attribute_code。

    动作拆为两条:
    - DELETE:该模板下全部属性的 (organization_id, privilege_type)
    - INSERT_AND_UPDATE:全部属性(带映射后的 group_membership)

    :return: [{'table':..., 'table_key':..., 'action':..., 'data': [...]}]
    """
    data_detail: List[Dict[str, Any]] = []
    try:
        # org_id = _get_org_id_by_location(session, location_id)
        # if not org_id:
        #     app_logger.warning(
        #         f"[xconfig_process] location={location_id} 未在 LOC_ORG_HIERARCHY 找到所属组织, skip")
        #     return data_detail

        attr_rows = session.query(XstoreConfigurationAttributes).filter(
            XstoreConfigurationAttributes.configuration_class == data_key,
        ).all()
        if not attr_rows:
            app_logger.warning(f"[xconfig_process] class={data_key} 无已保存配置, skip")
            return data_detail

        base = dict(xconfig_mapping.get('SEC_PRIVILEGE') or {})
        if not base:
            app_logger.warning("[xconfig_process] mapping.yaml 缺少 xconfig_mapping.SEC_PRIVILEGE")
            return data_detail

        organization_id = base.get('organization_id')
        gm_map = {
            str(k).strip(): str(v).strip()
            for k, v in (base.pop('group_membership_map', None) or {}).items()
        }
        description_prefix = base.pop('description_prefix', '_secPrivilege_')
        if not gm_map:
            app_logger.warning(
                "[xconfig_process] mapping.yaml 缺少 xconfig_mapping.SEC_PRIVILEGE.group_membership_map")
            return data_detail

        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        delete_rows: List[Dict[str, Any]] = []
        insert_rows: List[Dict[str, Any]] = []

        for attr in attr_rows:
            code = attr.attribute_code
            if not code:
                continue

            value = str(attr.attribute_value).strip() if attr.attribute_value is not None else ''
            group_membership = gm_map.get(value)
            if group_membership is None:
                app_logger.warning(
                    f"[xconfig_process] attr={code} attribute_value={attr.attribute_value!r} "
                    f"不在 group_membership_map 中, skip")
                continue

            # DELETE 只带主键列,避免把 authentication_req 等值带进 WHERE 语义
            delete_rows.append({
                'organization_id': organization_id,
                'privilege_type': code,
            })
            insert_rows.append({
                **base,
                'privilege_type': code,
                'group_membership': group_membership,
                'description': f"{description_prefix}{code}",
                # 'create_date': current_time,
                # 'update_date': current_time,
            })

        data_detail.append({
            'table': 'sec_privilege',
            'table_key': XCONFIG_TABLE_KEY,
            'action': 'DELETE_AND_INSERT',
            'data': insert_rows,
        })

        app_logger.info(
            f"[xconfig_process] class={data_key} location={location_id} "
            f"delete={len(delete_rows)} insert={len(insert_rows)}")
        return data_detail

    except Exception as e:
        app_logger.error(f"[xconfig_process] 处理配置下发数据失败: {str(e)}", exc_info=True)
        raise

def _load_yaml(filename: str, org_id: Optional[str] = None) -> Dict[str, Any]:
    """org 感知加载:优先 config/{org_id}/{filename},回退 config/{filename},都没有返回 {}"""
    key = (filename, org_id)
    if key in _CACHE:
        return _CACHE[key]

    base = get_config_dir()
    candidates = []
    if org_id:
        candidates.append(base / org_id / filename)
    candidates.append(base / filename)

    data: Dict[str, Any] = {}
    for path in candidates:
        if not path.exists():
            continue
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
            app_logger.info(f"Loaded xstore config: {path}")
            break
        except Exception as e:
            app_logger.error(f"Failed to load {path}: {str(e)}")

    _CACHE[key] = data
    return data


def reload() -> None:
    """清空缓存,配置热更新时调用"""
    _CACHE.clear()


def _localize(value: Any, lang: str) -> Any:
    """把 {zh:.., en:..} 拍平为指定语言字符串;dict 之外的值原样返回"""
    if isinstance(value, dict):
        if lang in value:
            return value.get(lang)
        if "en" in value:
            return value.get("en")
        for v in value.values():
            return v
        return None
    if isinstance(value, list):
        return [_localize(item, lang) for item in value]
    return value


def _localize_attribute(attr: Dict[str, Any], lang: str) -> Dict[str, Any]:
    out = dict(attr)
    for field in ("name", "description", "placeholder", "on_label", "off_label"):
        if field in out:
            out[field] = _localize(out[field], lang)
    if isinstance(out.get("options"), list):
        opts = []
        for opt in out["options"]:
            if isinstance(opt, dict) and "label" in opt:
                opt = dict(opt)
                opt["label"] = _localize(opt["label"], lang)
            opts.append(opt)
        out["options"] = opts
    return out


def get_attribute_pool(org_id: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
    """返回 {attribute_code: 属性定义} 映射"""
    data = _load_yaml(ATTR_POOL_FILE, org_id)
    pool: Dict[str, Dict[str, Any]] = {}
    for attr in data.get("attributes", []) or []:
        code = attr.get("attribute_code")
        if code:
            pool[code] = attr
    return pool


def get_group_attribute_codes(org_id: Optional[str] = None) -> Dict[str, List[str]]:
    """返回 {group_code: [attribute_code, ...]},顺序按属性池书写顺序"""
    data = _load_yaml(ATTR_POOL_FILE, org_id)
    groups: Dict[str, List[str]] = {}
    for attr in data.get("attributes", []) or []:
        gcode = attr.get("group")
        code = attr.get("attribute_code")
        if gcode and code:
            groups.setdefault(gcode, []).append(code)
    return groups


def _expand_refs(tpl: Dict[str, Any], pool: Dict[str, Dict[str, Any]],
                 group_codes: Dict[str, List[str]]) -> List[Dict[str, Any]]:
    """把模板的 groups + attributes 展开为有序属性引用列表(按 code 去重)。
    groups 先展开;attributes 后处理,遇到已存在的 code 则合并覆盖项。"""
    ordered: List[Dict[str, Any]] = []
    index: Dict[str, int] = {}

    for g in tpl.get("groups", []) or []:
        gcode = g.get("group_code") if isinstance(g, dict) else g
        for code in group_codes.get(gcode, []):
            if code in pool and code not in index:
                index[code] = len(ordered)
                ordered.append({"attribute_code": code})

    for ref in tpl.get("attributes", []) or []:
        ref = ref if isinstance(ref, dict) else {"attribute_code": ref}
        code = ref.get("attribute_code")
        if code in index:
            i = index[code]
            ordered[i] = {**ordered[i], **ref}   # 覆盖 required/default_value 等
        else:
            index[code] = len(ordered)
            ordered.append(ref)

    return ordered


def get_templates(org_id: Optional[str] = None) -> List[Dict[str, Any]]:
    data = _load_yaml(TEMPLATE_FILE, org_id)
    return data.get("templates", []) or []

def _get_export_status_counts(session: Session) -> Dict[str, Dict[str, int]]:
    """按 configuration_class(worker_task.data_key)统计最近一次下发批次的导出状态数量。
    参照 get_promotion_list:关联 worker_task 用 case/func.sum 取 N/E/D 计数;
    区别在于 xstore 配置无 last_session_id,故先按 data_key 取最大 session_id 的批次再统计。"""
    latest = (
        session.query(
            WorkerTask.data_key,
            func.max(WorkerTask.session_id).label("max_session"),
        )
        .filter(WorkerTask.data_type == "xstore_configuration")
        .group_by(WorkerTask.data_key)
        .subquery()
    )

    rows = (
        session.query(
            WorkerTask.data_key,
            func.sum(case((WorkerTask.status == "N", 1), else_=0)).label("count_N"),
            func.sum(case((WorkerTask.status == "E", 1), else_=0)).label("count_E"),
            func.sum(case((WorkerTask.status == "D", 1), else_=0)).label("count_D"),
        )
        .join(
            latest,
            and_(
                WorkerTask.data_key == latest.c.data_key,
                WorkerTask.session_id == latest.c.max_session,
            ),
        )
        .filter(WorkerTask.data_type == "xstore_configuration")
        .group_by(WorkerTask.data_key)
        .all()
    )

    return {
        data_key: {
            "New": count_N or 0,
            "Error": count_E or 0,
            "Done": count_D or 0,
        }
        for data_key, count_N, count_E, count_D in rows
    }

def list_template_classes(session: Session, org_id: Optional[str] = None,
                          lang: str = "en") -> List[Dict[str, Any]]:
    pool = get_attribute_pool(org_id)
    group_codes = get_group_attribute_codes(org_id)
    export_status_map = _get_export_status_counts(session)
    result = []
    for tpl in get_templates(org_id):
        refs = _expand_refs(tpl, pool, group_codes)
        configuration_class = tpl.get("configuration_class")
        result.append({
            "configuration_class": configuration_class,
            "name": _localize(tpl.get("name"), lang),
            "description": _localize(tpl.get("description"), lang),
            "attribute_count": len(refs),
            "export_status_counts": export_status_map.get(
                configuration_class, {"New": 0, "Error": 0, "Done": 0}),
        })
    return result


def resolve_template(configuration_class: str, org_id: Optional[str] = None,
                     lang: str = "en") -> Optional[Dict[str, Any]]:
    """按 configuration_class 找到模板,展开 groups+attributes 并合并属性池定义"""
    pool = get_attribute_pool(org_id)
    group_codes = get_group_attribute_codes(org_id)
    for tpl in get_templates(org_id):
        if tpl.get("configuration_class") != configuration_class:
            continue

        resolved: List[Dict[str, Any]] = []
        missing: List[str] = []
        for ref in _expand_refs(tpl, pool, group_codes):
            code = ref.get("attribute_code")
            base = pool.get(code)
            if base is None:
                missing.append(code)
                continue
            merged = dict(base)
            # 模板级覆盖 required / default_value 等
            for k, v in ref.items():
                if k != "attribute_code":
                    merged[k] = v
            resolved.append(_localize_attribute(merged, lang))

        return {
            "configuration_class": tpl.get("configuration_class"),
            "name": _localize(tpl.get("name"), lang),
            "description": _localize(tpl.get("description"), lang),
            "attributes": resolved,
            "missing_attributes": missing,
        }
    return None


def _serialize_attr_value(value: Any) -> str:
    """属性值序列化,与 PromotionAttributes 保持一致:
    None->"" ; bool->"true"/"false" ; list->逗号分隔 ; 其余->str(value)"""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple, set)):
        return ",".join(str(v) for v in value)
    return str(value)


async def submit_configuration(
        session: Session,
        org_id: str,
        configuration_class: str,
        attributes: Optional[List[Dict[str, Any]]] = None,
        segments: Optional[List[Dict[str, Any]]] = None,
        user_id: str = "system",
) -> Dict[str, Any]:
    """
    新增/修改配置(唯一键: org_id + configuration_class,整组覆盖式保存)
    - attributes -> xstore_configuration_attributes(attribute_code + 序列化 value)
    - segments   -> xstore_configuration_location_segments(segment_id + include)
    先按 (org_id, configuration_class) 删除旧行再写入新行,单次 commit 保证原子性
    """
    now = datetime.now()
    try:
        session.query(XstoreConfigurationAttributes).filter(
            XstoreConfigurationAttributes.org_id == org_id,
            XstoreConfigurationAttributes.configuration_class == configuration_class,
        ).delete(synchronize_session=False)

        session.query(XstoreConfigurationLocationSegments).filter(
            XstoreConfigurationLocationSegments.org_id == org_id,
            XstoreConfigurationLocationSegments.configuration_class == configuration_class,
        ).delete(synchronize_session=False)

        attr_map: Dict[str, Any] = {}
        for attr in attributes or []:
            code = attr.get("attribute_code")
            if code:
                attr_map[code] = attr.get("attribute_value")
        for code, value in attr_map.items():
            session.add(XstoreConfigurationAttributes(
                org_id=org_id,
                configuration_class=configuration_class,
                attribute_code=code,
                attribute_value=_serialize_attr_value(value),
                create_time=now,
                create_user=user_id,
            ))

        seg_map: Dict[int, int] = {}
        for seg in segments or []:
            sid = seg.get("segment_id")
            if sid is not None:
                seg_map[sid] = seg.get("include", 1)
        for sid, include in seg_map.items():
            session.add(XstoreConfigurationLocationSegments(
                org_id=org_id,
                configuration_class=configuration_class,
                segment_id=sid,
                include=include,
                create_time=now,
                create_user=user_id,
            ))

        session.commit()
        app_logger.info(
            f"[xconfig_submit] org={org_id} class={configuration_class} "
            f"attributes={len(attr_map)} segments={len(seg_map)} by={user_id}")
        return {
            "org_id": org_id,
            "configuration_class": configuration_class,
            "attribute_count": len(attr_map),
            "segment_count": len(seg_map),
        }
    except Exception as e:
        session.rollback()
        app_logger.error(f"[xconfig_submit] failed org={org_id} class={configuration_class}: {str(e)}")
        raise


async def get_configurations_by_org(
        session: Session,
        org_id: str,
        configuration_class: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """按 org_id 查询该组织下所有已保存配置(可选按 configuration_class 过滤),
    返回 [{configuration_class, attributes[], segments[]}]"""
    attr_query = session.query(XstoreConfigurationAttributes).filter(
        XstoreConfigurationAttributes.org_id == org_id)
    seg_query = session.query(XstoreConfigurationLocationSegments).filter(
        XstoreConfigurationLocationSegments.org_id == org_id)
    if configuration_class:
        attr_query = attr_query.filter(
            XstoreConfigurationAttributes.configuration_class == configuration_class)
        seg_query = seg_query.filter(
            XstoreConfigurationLocationSegments.configuration_class == configuration_class)

    result: Dict[str, Dict[str, Any]] = {}

    def _bucket(cc: str) -> Dict[str, Any]:
        return result.setdefault(cc, {
            "configuration_class": cc, "attributes": [], "segments": [],
        })

    for row in attr_query.all():
        _bucket(row.configuration_class)["attributes"].append({
            "attribute_code": row.attribute_code,
            "attribute_value": row.attribute_value,
        })
    for row in seg_query.all():
        _bucket(row.configuration_class)["segments"].append({
            "segment_id": row.segment_id,
            "include": row.include,
        })

    return list(result.values())

async def get_dispatch_store_list(session: Session, org_id: str,
                                  configuration_class: str) -> List[int]:
    """解析 (org_id, configuration_class) 下 include=1 的门店分群对应的门店(rtl_loc_id)列表(去重)。
    门店明细取自 SegmentsLocationDetail(condition 类型分群需先经 ETL 落明细后方可下发)。"""
    segment_ids = [
        row.segment_id for row in
        session.query(XstoreConfigurationLocationSegments).filter(
            XstoreConfigurationLocationSegments.org_id == org_id,
            XstoreConfigurationLocationSegments.configuration_class == configuration_class,
            XstoreConfigurationLocationSegments.include == 1,
        ).all()
    ]
    if not segment_ids:
        return []

    rows = session.query(SegmentsLocationDetail.rtl_loc_id).filter(
        SegmentsLocationDetail.segment_id.in_(segment_ids)
    ).distinct().all()
    return [row.rtl_loc_id for row in rows if row.rtl_loc_id is not None]


async def dispatch_configuration(session: Session, org_id: str, configuration_class: str,
                                 user_id: str = "system") -> Dict[str, Any]:
    """
    下发 xconfiguration 到 worker_task(仅 WORK 模式,无 MNT 分支)。
    参照 export_promotion:解析门店 -> create_worker_task(data_type='xstore_configuration', data_key=configuration_class)。
    门店仅取 include=1 的门店分群(include 恒为 1),整批下发使用同一 session_id。
    """
    locs = await get_dispatch_store_list(session, org_id, configuration_class)
    if not locs:
        app_logger.warning(
            f"[xconfig_dispatch] no store for org={org_id} class={configuration_class}, skip")
        return {"dispatched": False, "store_count": 0, "session_id": None}

    session_id = await create_worker_task(session, locs, 'xstore_configuration', configuration_class)
    app_logger.info(
        f"[xconfig_dispatch] org={org_id} class={configuration_class} "
        f"stores={len(locs)} session={session_id} by={user_id}")
    return {"dispatched": True, "store_count": len(locs), "session_id": session_id}


async def get_dispatch_status_list(
        session: Session,
        configuration_class: str,
        org_id: Optional[str] = None,
        key_word: str = None,
        page: int = 1,
        page_size: int = 10,
        lang: str = 'en',
) -> Dict[str, Any]:
    """查询某 configuration_class 最近一次下发在各门店的 worker_task 状态列表。
    参照 get_promotion_export_status;区别:xconfiguration 无 last_session_id,
    改用 data_type='xstore_configuration' + data_key=configuration_class 定位,并取最大 session_id 的批次。"""
    latest_session = session.query(func.max(WorkerTask.session_id)).filter(
        WorkerTask.data_type == 'xstore_configuration',
        WorkerTask.data_key == configuration_class,
    ).scalar()

    if latest_session is None:
        return {"total": 0, "page": page, "page_size": page_size, "session_id": None, "data": []}

    query = (
        session.query(
            WorkerTask.location_id,
            LOC_ORG_HIERARCHY.DESCRIPTION,
            WorkerTask.terminal_id,
            WorkerTask.status,
            WorkerTask.msg,
            WorkerTask.update_time,
            WorkerTask.session_id,
        )
        .outerjoin(
            LOC_ORG_HIERARCHY,
            and_(WorkerTask.location_id == LOC_ORG_HIERARCHY.ORG_VALUE,
                 LOC_ORG_HIERARCHY.ORG_CODE == 'STORE')
        )
        .filter(
            WorkerTask.data_type == 'xstore_configuration',
            WorkerTask.data_key == configuration_class,
            WorkerTask.session_id == latest_session,
        )
    )

    if org_id:
        query = query.filter(LOC_ORG_HIERARCHY.PARENT_VALUE == org_id)

    if key_word:
        query = query.filter(
            or_(
                WorkerTask.location_id.like(f"%{key_word}%"),
                LOC_ORG_HIERARCHY.DESCRIPTION.like(f"%{key_word}%"),
            )
        )

    total = query.count()
    results = (
        query.order_by(WorkerTask.location_id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )

    formatted_results = [
        {
            "location_id": item.location_id,
            "description": item.DESCRIPTION,
            "terminal_id": item.terminal_id,
            "status_color": item.status,
            "status": (
                get_message("status_error", lang) if item.status == "E"
                else get_message("status_done", lang) if item.status == "D"
                else get_message("status_pending", lang) if item.status == "N"
                else item.status
            ),
            "msg": item.msg,
            "download_time": item.update_time.strftime('%Y-%m-%d %H:%M') if item.update_time else None,
            "session_id": item.session_id,
        }
        for item in results
    ]

    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "session_id": latest_session,
        "data": formatted_results,
    }