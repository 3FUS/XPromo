from sqlalchemy import or_, and_
from sqlalchemy import func, literal, text, TypeDecorator
from sqlalchemy.types import CHAR, String
from models.model import SysMenu, SysRole, SysUser, SysUserRole, SysRoleMenuPermission, SysMenuPermission, \
    LOC_ORG_HIERARCHY, SysRoleOrgPermission,SysUserRoleINV,SysRoleMenuPermissionINV

import bcrypt
from datetime import datetime
from sqlalchemy.orm import Session
from service.utils import resolve_permissions_with_inheritance
import random
import string
from utils.logger import app_logger


class FixedChar(TypeDecorator):
    impl = CHAR

    def __init__(self, length=1):
        self.length = length
        super().__init__(length=length)


async def verify_password(session: Session, user_code: str, user_password: str) -> bool:
    result = session.query(SysUser.user_password).filter(
        SysUser.user_code == user_code
    ).first()
    if not result:
        app_logger.warning(f"User {user_code} does not exist")
        return False

    hashed_password = result[0]
    app_logger.debug(f"Password hash retrieved for user {user_code}: {hashed_password[:20]}...")

    # 验证密码
    try:
        password_match = bcrypt.checkpw(user_password.encode('utf-8'), hashed_password.encode('utf-8'))
        app_logger.info(f"Password verification for user {user_code}: {'Success' if password_match else 'Failed'}")

        if not password_match:
            app_logger.warning(
                f"Password mismatch for user {user_code}. Provided password hash does not match stored hash.")

        return password_match

    except Exception as bcrypt_error:
        app_logger.error(f"bcrypt error during password verification for user {user_code}: {str(bcrypt_error)}")
        app_logger.error(f"Hashed password format: {hashed_password[:20]}...")
        app_logger.error(f"Input password length: {len(user_password)}")
        raise


async def get_sys_user_configuration(session: Session, user_code: str) -> dict:
    result = session.query(SysUser.configuration, SysUser.user_name, SysUser.user_code, SysUser.user_status).filter(
        SysUser.user_code == user_code).first()
    if not result:
        return {"configuration": 0, "user_name": ""}
    return {"configuration": result[0], "user_name": result[1], "user_code": result[2], "user_status": result[3]}


async def create_sys_user(session: Session, User):
    hashed_password = bcrypt.hashpw(User.user_password.encode('utf-8'), bcrypt.gensalt())
    new_user = SysUser(
        user_code=User.user_code,
        user_name=User.user_name,
        user_password=hashed_password.decode('utf-8'),
        user_email=User.user_email,
        user_status=User.user_status,
        create_time=datetime.now(),
        create_user=User.create_user
    )
    session.add(new_user)
    session.commit()
    session.refresh(new_user)
    return new_user


async def change_user_password(session: Session, user_code: str, old_password: str, new_password: str):
    """
    修改用户密码
    :param session: 数据库会话
    :param user_code: 用户代码
    :param old_password: 旧密码
    :param new_password: 新密码
    :return: 是否修改成功
    """
    # 验证旧密码是否正确
    password_valid = await verify_password(session, user_code, old_password)
    app_logger.info(f"Password verification result for user {user_code}: {'Success' if password_valid else 'Failed'}")

    if not password_valid:
        app_logger.warning(f"Password verification failed for user {user_code}: incorrect old password provided")
        raise ValueError("原密码错误")

    # 获取用户对象
    user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    if not user:
        raise ValueError("用户不存在")

    # 更新密码
    hashed_password = bcrypt.hashpw(new_password.encode('utf-8'), bcrypt.gensalt())
    user.user_password = hashed_password.decode('utf-8')
    user.update_time = datetime.now()

    session.commit()
    session.refresh(user)

    return True


async def reset_user_password(session: Session, user_code: str) -> str:
    """
    重置用户密码为 6 位随机密码
    :param session: 数据库会话
    :param user_code: 用户代码
    :return: 返回 6 位明文随机密码
    """
    # 检查用户是否存在
    user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    if not user:
        raise ValueError("用户不存在")

    # 生成 6 位随机密码（包含大小写字母和数字）
    characters = string.ascii_letters + string.digits
    random_password = ''.join(random.choice(characters) for _ in range(6))

    # 加密密码
    hashed_password = bcrypt.hashpw(random_password.encode('utf-8'), bcrypt.gensalt())

    # 更新用户密码
    user.user_password = hashed_password.decode('utf-8')
    user.update_time = datetime.now()

    session.commit()
    session.refresh(user)

    app_logger.info(f"Password reset for user {user_code}")

    return random_password

async def delete_user_by_code(session: Session, user_code: str):
    session.query(SysUserRole).filter(SysUserRole.user_code == user_code).delete(synchronize_session=False)
    user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    if user:
        session.delete(user)
        session.commit()
        return True
    return False


async def delete_role_by_code(session: Session, role_code: str, system_code: str = None):
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    session.query(UserRoleModel).filter(UserRoleModel.role_code == role_code).delete(synchronize_session=False)
    query = session.query(SysRole).filter(SysRole.role_code == role_code)
    if system_code is not None:
        query = query.filter(SysRole.system_code == system_code)
    role = query.first()
    if role:
        session.delete(role)
        session.commit()
        return True
    return False


async def fetch_user_list(session: Session, key_word: str, system_code: str, pageNo: int = 1, pageSize: int = 20):
    try:
        UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
        app_logger.info(
            f"Starting to fetch user list with parameters: key_word={key_word}, pageNo={pageNo}, pageSize={pageSize}")

        role_filter_query = session.query(SysRole.role_code).filter(SysRole.role_status == 'active')
        if system_code is not None:
            role_filter_query = role_filter_query.filter(SysRole.system_code == system_code)

        query = session.query(
            SysUser.user_code,
            SysUser.user_name,
            func.string_agg(UserRoleModel.role_code, literal(',', type_=FixedChar(1))).label('role_codes'),
            SysUser.user_email,
            SysUser.create_time,
            SysUser.user_status
        ).outerjoin(
            UserRoleModel,
            and_(
                SysUser.user_code == UserRoleModel.user_code,
                UserRoleModel.role_code.in_(role_filter_query)
            )
        ).group_by(
            SysUser.user_code,
            SysUser.user_name,
            SysUser.user_email,
            SysUser.create_time,
            SysUser.user_status
        )

        # 添加关键词搜索条件
        if key_word:
            key_word = f"%{key_word}%"
            query = query.filter(
                (SysUser.user_code.like(key_word)) |
                (SysUser.user_name.like(key_word))
            )

        # 按用户字段分组
        query = query.group_by(
            SysUser.user_code,
            SysUser.user_name,
            SysUser.user_email,
            SysUser.create_time,
            SysUser.user_status
        )

        # 排序和分页
        query = query.order_by(SysUser.create_time.desc())
        total = query.count()
        app_logger.debug(f"Total users matching criteria: {total}")

        items = query.offset((pageNo - 1) * pageSize).limit(pageSize).all()
        app_logger.debug(f"Retrieved {len(items)} users for page {pageNo}")

        formatted_items = []
        for item in items:
            try:

                item_dict = item._asdict() if hasattr(item, '_asdict') else vars(item)

                create_time = item_dict.get('create_time')
                role_codes = item_dict.get('role_codes')
                formatted_item = {
                    **item_dict,
                    'role_codes': role_codes if role_codes is not None else "",
                    'create_time': create_time.strftime('%Y-%m-%d %H:%M') if create_time else None
                }
                formatted_items.append(formatted_item)
            except Exception as item_error:
                app_logger.warning(f"Error processing item: {str(item_error)}, item: {repr(item)}")
                continue

        result = {
            "total": total,
            "page": pageNo,
            "page_size": pageSize,
            "data": formatted_items
        }

        app_logger.info(f"Successfully fetched user list, returning {len(formatted_items)} items")
        return result

    except Exception as e:
        app_logger.error(f"Error occurred while fetching user list: {str(e)}", exc_info=True)
        raise Exception(f"Failed to fetch user list: {str(e)}")


async def get_user_by_code(session: Session, user_code: str):
    user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    return user


async def update_sys_user(session: Session, user_code: str, User):
    updated_user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    if updated_user:
        if User.user_password:
            hashed_password = bcrypt.hashpw(User.user_password.encode('utf-8'), bcrypt.gensalt())
            updated_user.user_password = hashed_password.decode('utf-8')
        updated_user.user_name = User.user_name
        updated_user.user_email = User.user_email
        updated_user.user_status = User.user_status
        updated_user.update_time = User.update_time
        updated_user.update_user = User.update_user
        session.commit()
        session.refresh(updated_user)
    return updated_user


async def create_sys_role(session: Session, role):
    new_role = SysRole(
        role_code=role.role_code,
        org_id=role.org_id,
        role_status=role.role_status,
        role_description=role.role_description,
        system_code=role.system_code,
        role_type=getattr(role, 'role_type', None) or None,
        create_time=datetime.now(),
        create_user=role.create_user
    )
    session.add(new_role)
    session.commit()
    session.refresh(new_role)
    return new_role


async def fetch_role_list(session: Session, key_word: str = '', system_code: str = None, pageNo: int = 1, pageSize: int = 20):
    try:
        UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
        app_logger.info(
            f"Starting to fetch role list with parameters: key_word={key_word}, pageNo={pageNo}, pageSize={pageSize}")

        # 使用提供的SQL逻辑进行查询
        query = session.query(
            SysRole.org_id,
            SysRole.role_code,
            SysRole.role_description,
            SysRole.role_status,
            SysRole.system_code,
            SysRole.role_type,
            SysRole.create_time,
            func.count(UserRoleModel.user_code).label('user_count')
        ).outerjoin(UserRoleModel, SysRole.role_code == UserRoleModel.role_code) \
            .group_by(
            SysRole.org_id,
            SysRole.role_code,
            SysRole.role_description,
            SysRole.role_status,
            SysRole.system_code,
            SysRole.role_type,
            SysRole.create_time
        )

        if key_word:
            key_word = f"%{key_word}%"
            query = query.filter(
                (SysRole.role_code.like(key_word)) |
                (SysRole.role_description.like(key_word))
            )

        if system_code:
            query = query.filter(SysRole.system_code == system_code)

        query = query.order_by(SysRole.create_time.desc())

        total = query.count()
        app_logger.debug(f"Total roles matching criteria: {total}")

        items = query.offset((pageNo - 1) * pageSize).limit(pageSize).all()
        app_logger.debug(f"Retrieved {len(items)} roles for page {pageNo}")

        # 格式化结果
        formatted_items = []
        for item in items:
            try:
                item_dict = item._asdict() if hasattr(item, '_asdict') else vars(item)
                create_time = item_dict.get('create_time')
                formatted_item = {
                    **item_dict,
                    'create_time': create_time.strftime('%Y-%m-%d %H:%M') if create_time else None
                }
                formatted_items.append(formatted_item)
            except Exception as item_error:
                app_logger.warning(f"Error processing item: {str(item_error)}, item: {repr(item)}")
                continue

        result = {
            "total": total,
            "page": pageNo,
            "page_size": pageSize,
            "data": formatted_items
        }

        app_logger.info(f"Successfully fetched role list, returning {len(formatted_items)} items")
        return result

    except Exception as e:
        app_logger.error(f"Error occurred while fetching role list: {str(e)}", exc_info=True)
        raise Exception(f"Failed to fetch role list: {str(e)}")


async def get_role_by_code(session: Session, role_code: str,system_code:str=None):
    query = session.query(SysRole).filter(SysRole.role_code == role_code)
    if system_code is not None:
        query = query.filter(SysRole.system_code == system_code)
    role = query.first()
    return role


async def update_sys_role(session: Session, role_code: str, role,system_code:str=None):
    query = session.query(SysRole).filter(SysRole.role_code == role_code)
    if system_code is not None:
        query = query.filter(SysRole.system_code == system_code)
    updated_role = query.first()
    if updated_role:
        updated_role.role_status = role.role_status
        updated_role.org_id = role.org_id
        updated_role.role_description = role.role_description
        updated_role.role_type = role.role_type
        updated_role.update_time = role.update_time
        updated_role.update_user = role.update_user
        session.commit()
        session.refresh(updated_role)
    return updated_role

async def create_sys_user_role(session: Session, user_roles, user_code,system_code='XPRMO'):
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    query = session.query(UserRoleModel)
    if user_code is not None:
        query = query.filter(UserRoleModel.user_code == user_code)
        if system_code is not None:
            query = query.filter(
                UserRoleModel.role_code.in_(
                    session.query(SysRole.role_code).filter(SysRole.system_code == system_code)
                )
            )
        deleted_count = query.delete(synchronize_session=False)
        # session.commit()

    created_details = []
    for role in user_roles:
        new_user_role = UserRoleModel(
            user_code=user_code,
            role_code=role.role_code,
            create_time=datetime.now()
        )
        session.add(new_user_role)
        created_details.append(new_user_role)
    session.commit()
    for detail in created_details:
        session.refresh(detail)
    return created_details


async def get_role_by_user_code(session: Session, user_code: str, system_code: str='XPRMO'):
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    role = session.query(UserRoleModel).filter(UserRoleModel.user_code == user_code).all()
    return role


async def update_user_status(session, user_code, user_status):
    updated_user = session.query(SysUser).filter(SysUser.user_code == user_code).first()
    if updated_user:
        updated_user.user_status = user_status
        session.commit()
        session.refresh(updated_user)
    return updated_user


async def update_role_status(session, role_code, role_status):
    updated_role = session.query(SysRole).filter(SysRole.role_code == role_code).first()
    if updated_role:
        updated_role.role_status = role_status
        session.commit()
        session.refresh(updated_role)
    return updated_role


async def get_org_id_by_user_code(session: Session, user_code: str, system_code: str='XPRMO'):
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    query = session.query(SysRole.org_id).join(
        UserRoleModel, SysRole.role_code == UserRoleModel.role_code
    ).filter(
        UserRoleModel.user_code == user_code,
        SysRole.role_status == 'active'
    )

    org_ids = query.all()

    # 将查询结果转换为列表格式并去除None值和重复值
    result = list(set(org_id[0] for org_id in org_ids if org_id[0] is not None))

    return result


async def get_user_organizations(session: Session, user_code: str, org_config: dict,system_code:str='XPRMO'):
    # 获取用户关联的组织IDs
    org_ids = await get_org_id_by_user_code(session, user_code,system_code)

    # 从配置中获取所有组织信息
    organizations = org_config.get('organizations', [])

    # 创建组织ID到组织信息的映射
    org_mapping = {org['org_id']: org for org in organizations}

    # 构建结果列表，只包含用户有权访问的组织
    result = []
    for org_id in org_ids:
        if org_id in org_mapping:
            org_info = org_mapping[org_id]
            result.append({
                'org_id': org_id,
                'org_name': org_info.get('org_name', ''),
                'org_name_zh': org_info.get('org_name_zh', ''),
                'country_code': org_info.get('country_code', ''),
                'currency': org_info.get('currency', ''),
                'timezone': org_info.get('timezone', ''),
                'active': org_info.get('active', False)
            })

    return result


async def get_permissions_with_user(session: Session, user_code: str, system_code: str='XPRMO'):
    # 获取用户的所有角色
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    RoleMenuPermModel = SysRoleMenuPermissionINV if system_code == 'INV' else SysRoleMenuPermission

    app_logger.info(f"Starting to fetch permissions for user_code={user_code}, system_code={system_code}")

    # 获取用户的所有角色
    user_roles = session.query(UserRoleModel.role_code).join(
        SysRole, SysRole.role_code == UserRoleModel.role_code
    ).filter(
        UserRoleModel.user_code == user_code,
        SysRole.role_status == 'active',
        SysRole.system_code == system_code
    ).all()
    if not user_roles:
        raise ValueError("User has no roles assigned")


    role_codes = [ur.role_code for ur in user_roles]

    # 获取系统中所有菜单
    menus = session.query(SysMenu).all()

    role_permissions = (
        session.query(RoleMenuPermModel.menu_code, RoleMenuPermModel.permission_type)
            .filter(RoleMenuPermModel.role_code.in_(role_codes))
            .all()
    )

    # 构建权限映射
    user_perm_map = {}
    for menu_code, permission_type in role_permissions:
        if menu_code not in user_perm_map:
            user_perm_map[menu_code] = set()
        user_perm_map[menu_code].add(permission_type)

    result_menus = []

    for menu in menus:
        menu_code = menu.menu_code
        # available_perms = list(permission_template.get(menu_code, []))
        user_perms = user_perm_map.get(menu_code, set())

        # 构建权限字典：所有权限字段都存在，只有用户拥有的为 True
        # perms_dict = {p: (p in user_perms) for p in available_perms}
        perms_dict = {p: True for p in user_perms}
        result_menu = {
            # "parent_code": menu.parent_code or "",
            "menu_code": menu.menu_code,
            # "menu_name": menu.menu_name,
            "permissions": perms_dict
        }

        result_menus.append(result_menu)

    return result_menus


async def get_permissions_with_role(session: Session, role_code: str, system_code: str = None):
    RoleMenuPermModel = SysRoleMenuPermissionINV if system_code == 'INV' else SysRoleMenuPermission
    role = session.query(SysRole).filter(SysRole.role_code == role_code).first()
    if not role:
        role_code = None

    # 查询菜单，根据 system_code 过滤
    menus_query = session.query(SysMenu)
    if system_code is not None:
        menus_query = menus_query.filter(SysMenu.system_code == system_code)
    menus = menus_query.order_by(SysMenu.sort_order).all()

    # 获取菜单支持的所有权限（来自 sys_menu_permission）
    menu_perm_query = session.query(SysMenuPermission)
    if system_code is not None:
        menu_perm_query = menu_perm_query.filter(
            SysMenuPermission.menu_code.in_([m.menu_code for m in menus])
        )
    menu_perm_results = menu_perm_query.all()

    permission_template = {}
    for perm in menu_perm_results:
        if perm.menu_code not in permission_template:
            permission_template[perm.menu_code] = set()
        permission_template[perm.menu_code].add(perm.permission_type)

    # 查询角色已配置的权限（来自 sys_role_menu_permission）
    role_perm_query = session.query(RoleMenuPermModel).filter(
        RoleMenuPermModel.role_code == role_code
    )
    if system_code is not None:
        role_perm_query = role_perm_query.filter(
            RoleMenuPermModel.menu_code.in_([m.menu_code for m in menus])
        )
    role_permissions = role_perm_query.all()

    # 构建权限映射
    role_perm_map = {}
    for rp in role_permissions:
        if rp.menu_code not in role_perm_map:
            role_perm_map[rp.menu_code] = set()
        role_perm_map[rp.menu_code].add(rp.permission_type)

    result_menus = []

    for menu in menus:
        menu_code = menu.menu_code
        available_perms = list(permission_template.get(menu_code, []))
        role_perms = role_perm_map.get(menu_code, set())

        # 构建权限字典
        perms_dict = {p: (p in role_perms) for p in available_perms}

        result_menu = {
            "parent_code": menu.parent_code or "",
            "menu_code": menu_code,
            "menu_name": menu.menu_name,
            "permissions": perms_dict
        }

        result_menus.append(result_menu)
    org_data = [] if role_code is None else await get_org_permissions_with_role(session, [role_code])
    return {
        "code": 200,
        "role": role,
        "data": result_menus,
        "org_data": org_data
    }


async def batch_update_role_permissions(session: Session, role_code: str, menu_permissions: dict,system_code: str = 'XPRMO'):
    RoleMenuPermModel = SysRoleMenuPermissionINV if system_code == 'INV' else SysRoleMenuPermission
    role = session.query(SysRole).filter(SysRole.role_code == role_code).first()
    if not role:
        raise ValueError("Role not found")

    try:
        deleted = session.query(RoleMenuPermModel).filter(RoleMenuPermModel.role_code == role_code).delete()

        inserted = 0
        for item in menu_permissions or []:
            menu_code = item.get('menu_code')
            for permission_type, checked in (item.get('permissions') or {}).items():
                if not checked:
                    continue
                session.add(RoleMenuPermModel(
                    role_code=role_code,
                    menu_code=menu_code,
                    permission_type=permission_type,
                    create_time=datetime.now()
                ))
                inserted += 1

        session.commit()
        app_logger.info(
            f"[role_perm] saved: role_code={role_code}, table={RoleMenuPermModel.__tablename__}, "
            f"deleted={deleted}, inserted={inserted}"
        )
        return {"code": 200, "message": "Permissions updated successfully"}
    except Exception as e:
        session.rollback()
        app_logger.exception(f"[role_perm] failed: role_code={role_code}, error={e}")
        raise ValueError(f"Failed to update permissions: {str(e)}")

async def batch_update_role_org_permissions(session: Session, role_code: str, org_permissions: list,role_type:str=None):
    role = session.query(SysRole).filter(SysRole.role_code == role_code).first()
    if not role:
        raise ValueError("Role not found")
    else:
        app_logger.info(f"Updating org permissions for role_code={role_code}, role_type={role_type}")
    try:
        with session.begin_nested():
            session.query(SysRoleOrgPermission).filter(SysRoleOrgPermission.role_code == role_code).delete()
            if role_type!="store":
                for item in org_permissions:
                    parts = item.split(':')
                    new_permission = SysRoleOrgPermission(
                        role_code=role_code,
                        org_code=parts[0],
                        org_value=parts[1],
                        create_time=datetime.now()
                    )
                    session.add(new_permission)
            else:
                app_logger.info("Updating store org permissions")
            session.commit()
        return {"code": 200, "message": "Permissions updated successfully"}
    except Exception as e:
        session.rollback()
        raise ValueError(f"Failed to update org permissions: {str(e)}")


async def get_org_permissions_with_role(session: Session, role_code: list):
    try:
        org_records = session.query(
            SysRoleOrgPermission.org_code,
            SysRoleOrgPermission.org_value
        ).filter(
            SysRoleOrgPermission.role_code.in_(role_code)
        ).distinct().all()

        return [f"{record.org_code}:{record.org_value}" for record in org_records]

    except Exception as e:
        raise ValueError(f"Failed to get org permissions: {str(e)}")


def remove_empty_children(node):
    if isinstance(node, dict):
        if "children" in node:
            if not node["children"]:
                del node["children"]
            else:
                for child in node["children"]:
                    remove_empty_children(child)
    return node


async def get_org_hierarchy(session: Session, org_id=None):
    try:
        # org_id = None
        if org_id is not None:
            all_nodes = session.query(LOC_ORG_HIERARCHY).filter(
                or_(
                    and_(LOC_ORG_HIERARCHY.ORG_CODE == 'SALESORG', LOC_ORG_HIERARCHY.ORG_VALUE == org_id),
                    and_(LOC_ORG_HIERARCHY.ORG_CODE == 'STORE', LOC_ORG_HIERARCHY.PARENT_VALUE == org_id)
                )
            ).all()
        else:
            # 如果没有提供org_id，返回所有数据（保持向后兼容）
            all_nodes = session.query(LOC_ORG_HIERARCHY).all()

        app_logger.info(f"Converting {len(all_nodes)} nodes to flat data structure")

        flat_data = [
            {
                "org_code": node.ORG_CODE,
                "org_value": node.ORG_VALUE,
                "parent_code": node.PARENT_CODE or "",
                "parent_value": node.PARENT_VALUE or ""
            }
            for node in all_nodes
        ]

        app_logger.info(f"Successfully converted to flat data with {len(flat_data)} ,type: {type(flat_data)} items")

        tree_data = build_generic_tree(flat_data, None, org_id)
        app_logger.info(f"Built tree with {len(tree_data)} root nodes, type: {type(tree_data)}")
        # if org_id:
        #     tree_data = [{"title": "*:*",
        #                   "value": "*:*",
        #                   "children": tree_data}]
        app_logger.info(f"Built tree with {len(tree_data)} root nodes")

        cleaned_tree = [remove_empty_children(n) for n in tree_data]
        app_logger.info(f"Tree cleaning completed, final tree has {len(cleaned_tree)} root nodes")

        return {
            "code": 200,
            "data": cleaned_tree
        }

    except Exception as e:
        raise ValueError(f"Failed to get org hierarchy: {str(e)}")


class OrgNode:
    def __init__(self, org_code, org_value, description=None):
        self.org_code = org_code
        self.org_value = org_value
        self.description = description or ""
        self.children = []
        self.has_permission = False

    def dict(self):
        return {
            "org_code": self.org_code,
            "org_value": self.org_value,
            "description": self.description,
            "children": [child.dict() for child in self.children if self.children],
            "has_permission": self.has_permission
        }

def build_generic_tree(all_nodes, node_factory=None, org_id=None):
    if node_factory is None:
        def default_node_factory(org_code, org_value, description=None):
            return {
                "title": f"{org_code}:{org_value}",
                "value": f"{org_code}:{org_value}",
                "description": description or "",
                "children": []
            }

        node_factory = default_node_factory

    # Step 1: 创建所有节点
    node_map = {}
    for node in all_nodes:
        key = (node["org_code"], node["org_value"])
        if key not in node_map:
            node_map[key] = node_factory(node["org_code"], node["org_value"], node.get("description"))

    app_logger.debug(f"Created {len(node_map)} unique nodes from {len(all_nodes)} input nodes")

    # Step 2: 建立父子关系
    for node in all_nodes:
        key = (node["org_code"], node["org_value"])
        parent_key = (node["parent_code"], node["parent_value"]) if node["parent_code"] else None

        current_node = node_map[key]

        if parent_key and parent_key in node_map:
            parent_node = node_map[parent_key]
            if isinstance(parent_node, dict) and "children" in parent_node:
                parent_node["children"].append(current_node)
            elif hasattr(parent_node, 'children'):
                parent_node.children.append(current_node)

    # Step 3: 收集根节点
    root_nodes = []
    for node in all_nodes:
        key = (node["org_code"], node["org_value"])
        parent_key = (node["parent_code"], node["parent_value"]) if node["parent_code"] else None
        if parent_key is None:
            root_nodes.append(node_map[key])
        if org_id and node["parent_code"] == 'COUNTRY':
            root_nodes.append(node_map[key])

    app_logger.debug(f"Found {len(root_nodes)} root nodes out of {len(all_nodes)} total nodes")
    app_logger.info(
        f"Successfully built generic tree with {len(root_nodes)} root nodes and {len(node_map)} total nodes")

    return root_nodes


def mark_permissions_downward(node, permissions):
    key = (node.org_code, node.org_value)
    node.has_permission = key in permissions

    if node.children:
        for child in node.children:
            # 如果父节点有权限，则子节点自动拥有权限
            child_key = (child.org_code, child.org_value)
            child.has_permission = node.has_permission or (child_key in permissions)
            mark_permissions_downward(child, permissions)



def convert_to_tree_data_with_permission(nodes):
    def recursive_convert(node):
        node_title = f"{node.org_code}:{node.org_value}"
        node_value = f"{node.org_code}:{node.org_value}"

        children = []
        if node.children:
            for child in node.children:
                children.append(recursive_convert(child))

        return {
            "title": node_title,
            "value": node_value,
            "description": getattr(node, 'description', ""),
            "has_permission": getattr(node, 'has_permission', False),
            "children": children if children else None
        }

    tree_data = []
    for root in nodes:
        tree_data.append(recursive_convert(root))
    return tree_data


def filter_permission_nodes(node):
    if not hasattr(node, 'children') or not node.children:
        return node.has_permission

    valid_children = [child for child in node.children if filter_permission_nodes(child)]

    # 更新当前节点的子节点列表
    node.children = valid_children

    # 如果当前节点自身有权限或包含有效子节点，则保留该节点
    return node.has_permission or len(valid_children) > 0


async def get_max_permission_nodes(session: Session, user_code: str, system_code: str = None, org_id: str = None):
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    app_logger.info(f"Starting to get max permission nodes for role_code: {user_code}")

    user_roles = session.query(UserRoleModel.role_code,SysRole.role_type).join(
        SysRole, SysRole.role_code == UserRoleModel.role_code
    ).filter(
        UserRoleModel.user_code == user_code,
        SysRole.role_status == 'active'
    )
    if system_code is not None:
        user_roles = user_roles.filter(SysRole.system_code == system_code)
    user_roles = user_roles.all()

    if not user_roles:
        raise ValueError("User has no roles assigned")

    role_codes = [ur.role_code for ur in user_roles]
    try:
        permission_strings = await get_org_permissions_with_role(session, role_codes)
        app_logger.debug(f"Retrieved {len(permission_strings)} permission strings for role {role_codes}")

        raw_permissions = {
            tuple(ps.split(":", 1)) for ps in permission_strings if ":" in ps
        }
        app_logger.debug(f"Parsed {len(raw_permissions)} raw permissions from permission strings")

        resolved_permissions = resolve_permissions_with_inheritance(session, raw_permissions)
        app_logger.debug(f"Resolved {len(resolved_permissions)} permissions with inheritance")

        if org_id is not None:
            all_nodes = session.query(LOC_ORG_HIERARCHY).filter(
                or_(
                    and_(LOC_ORG_HIERARCHY.ORG_CODE == 'SALESORG', LOC_ORG_HIERARCHY.ORG_VALUE == org_id),
                    and_(LOC_ORG_HIERARCHY.ORG_CODE == 'STORE', LOC_ORG_HIERARCHY.PARENT_VALUE == org_id)
                )
            ).all()
            app_logger.info(f"Retrieved {len(all_nodes)} organization hierarchy nodes for org_id: {org_id}")
        else:
            all_nodes = session.query(LOC_ORG_HIERARCHY).all()

        app_logger.debug(f"Retrieved {len(all_nodes)} organization hierarchy nodes")

        flat_data = [
            {
                "org_code": node.ORG_CODE,
                "org_value": node.ORG_VALUE,
                "description": node.DESCRIPTION or "",
                "parent_code": node.PARENT_CODE or "",
                "parent_value": node.PARENT_VALUE or ""
            }
            for node in all_nodes
        ]
        app_logger.debug(f"Converted {len(flat_data)} nodes to flat data structure")

        tree_roots = build_generic_tree(flat_data, lambda code, value, desc=None: OrgNode(code, value, desc), org_id)
        app_logger.debug(f"Built {len(tree_roots)} tree roots")

        # if org_id:
        #     tree_roots = [{"title": "*:*",
        #                    "value": "*:*",
        #                    "children": tree_roots}]
        for root in tree_roots:
            mark_permissions_downward(root, resolved_permissions)
        app_logger.debug("Marked permissions downward through the tree")

        filtered_roots = [root for root in tree_roots if filter_permission_nodes(root)]
        app_logger.debug(f"Filtered to {len(filtered_roots)} roots after permission filtering")

        result = convert_to_tree_data_with_permission(filtered_roots)
        app_logger.info(f"Successfully generated permission tree with {len(result)} root nodes")

        return result

    except Exception as e:
        app_logger.error(f"Error occurred while getting max permission nodes for user {user_code}: {str(e)}",
                         exc_info=True)
        raise


async def _get_staff_store_codes(session: Session, user_code: str) -> set:
    """
    查询 staff 表中该员工（staff_code = user_code）归属的门店代码集合。

    仅用于 role_type='store' 的角色：这类角色的门店范围不由 sys_role_org_permission 配置，
    而是取决于员工在 staff 表中的归属门店。

    :param session: 数据库会话
    :param user_code: 用户代码（等同 staff_code）
    :return: 门店代码集合 set[str]
    """
    try:
        rows = session.execute(
            text("SELECT DISTINCT CAST(rtl_loc_id AS VARCHAR(60)) AS store_code"
                 " FROM hrs_employee_store"
                 " WHERE employee_id = :staff_code"
                 " AND rtl_loc_id IS NOT NULL"),
            {"staff_code": str(user_code).strip()},
        ).fetchall()
    except Exception as e:
        # 查询异常时不额外放权，保持调用方已解析出的权限范围
        app_logger.warning(f"user={user_code}, 查询 staff 门店失败，跳过补充: {str(e)}", exc_info=True)
        return set()

    codes = {str(r[0]).strip() for r in rows if r[0] is not None and str(r[0]).strip()}

    if codes:
        app_logger.info(f"user={user_code}, role_type=store, 从 staff 补充 STORE 权限: {codes}")
    return codes

async def get_user_store_permissions(session: Session, user_code: str, system_code: str = None, org_id: str = None):
    """
    获取用户所对应角色的所有门店（STORE 级别）权限代码列表。

    与 get_max_permission_nodes 使用完全相同的入参和权限解析逻辑：
    先解析用户角色 -> 查询角色数据权限 -> 应用层级继承展开，
    但最终只提取最后一层 STORE 级别的门店代码（ORG_VALUE）列表。

    :param session: 数据库会话
    :param user_code: 用户代码
    :param system_code: 系统编码（'INV' 时使用 SysUserRoleINV 关联表）
    :param org_id: 可选，指定 SALESORG，仅返回该组织下的门店；为空则返回全部有权限的门店
    :return: 门店代码列表 list[str]
    """
    UserRoleModel = SysUserRoleINV if system_code == 'INV' else SysUserRole
    app_logger.info(f"Starting to get store permissions for user_code: {user_code}, system_code: {system_code}")

    # 1. 查询用户关联的有效角色（按 system_code 过滤）
    user_roles = session.query(UserRoleModel.role_code,SysRole.role_type).join(
        SysRole, SysRole.role_code == UserRoleModel.role_code
    ).filter(
        UserRoleModel.user_code == user_code,
        SysRole.role_status == 'active'
    )
    if system_code is not None:
        user_roles = user_roles.filter(SysRole.system_code == system_code)
    user_roles = user_roles.all()

    if not user_roles:
        raise ValueError("User has no roles assigned")

    role_codes = [ur.role_code for ur in user_roles]

    try:
        # 2. 获取角色在数据权限表中直接配置的权限（org_code:org_value）
        permission_strings = await get_org_permissions_with_role(session, role_codes)
        app_logger.debug(f"Retrieved {len(permission_strings)} permission strings for roles {role_codes}")

        raw_permissions = {
            tuple(ps.split(":", 1)) for ps in permission_strings if ":" in ps
        }

        # 3. 应用继承展开，将父级权限（如 SALESORG/COUNTRY）下钻到所有子孙节点（含 STORE）
        resolved_permissions = resolve_permissions_with_inheritance(session, raw_permissions)
        app_logger.debug(f"Resolved {len(resolved_permissions)} permissions with inheritance")

        # 4. 提取最后一层 STORE 级别的门店代码，并按 org_id 做可选过滤
        if org_id is not None:
            store_nodes = session.query(LOC_ORG_HIERARCHY).filter(
                and_(
                    LOC_ORG_HIERARCHY.ORG_CODE == 'STORE',
                    LOC_ORG_HIERARCHY.PARENT_VALUE == org_id
                )
            ).all()
        else:
            store_nodes = session.query(LOC_ORG_HIERARCHY).filter(
                LOC_ORG_HIERARCHY.ORG_CODE == 'STORE'
            ).all()

        store_codes = sorted({
            node.ORG_VALUE for node in store_nodes
            if (node.ORG_CODE, node.ORG_VALUE) in resolved_permissions
        })
        # 5. 只要有一个 role_type='store' 的角色，就把该员工在 staff 表中的归属门店并入结果
        if any((ur.role_type or '').strip().lower() == 'store' for ur in user_roles):
            staff_store_codes = await _get_staff_store_codes(session, user_code)
            if staff_store_codes:
                store_codes = sorted(
                    {str(code).strip() for code in (set(store_codes) | staff_store_codes) if str(code).strip()}
                )

        app_logger.info(f"Successfully resolved {len(store_codes)} store permissions for user {user_code}")
        return store_codes

    except Exception as e:
        app_logger.error(f"Error occurred while getting store permissions for user {user_code}: {str(e)}",
                         exc_info=True)
        raise